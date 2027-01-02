use crate::{
    AktorOperation,
    waker::{StoredWaker, report_waker_panic},
};
use core::{
    cell::RefCell,
    future::Future,
    mem::ManuallyDrop,
    pin::Pin,
    task::{Context, Poll},
};
use std::sync::{Arc, Weak};

struct CallWaiter {
    operation: AktorOperation,
    wake: StoredWaker,
    #[cfg(all(any(aktor_dedicated, aktor_browser_threads), panic = "unwind"))]
    stop: Option<crate::work::WokenAtStop>,
    #[cfg(all(aktor_dedicated, panic = "unwind"))]
    actor: Option<BlockedActor>,
}

#[cfg(all(aktor_dedicated, panic = "unwind"))]
struct BlockedActor {
    kill: crate::AktorKillSwitch,
    _stopping: Pin<Box<dyn Future<Output = ()> + Send + Sync>>,
}
#[cfg(all(aktor_dedicated, panic = "unwind"))]
impl BlockedActor {
    fn register(cx: &mut Context<'_>) -> Option<Self> {
        if !CURRENT.with_borrow(|turn| turn.blocked && !turn.ending) {
            return None;
        }

        let kill = crate::owner_tasks::native_stopping()?.owner.kill.clone();
        let mut stopping = Box::pin(kill.wait_stopping());
        let _ = stopping.as_mut().poll(cx);

        Some(Self {
            kill,
            _stopping: stopping,
        })
    }
}

pub struct DeadCall {
    operation: AktorOperation,
    waiter: Option<Arc<CallWaiter>>,
    #[cfg(aktor_dedicated)]
    closing: Option<crate::group::CallWait>,
    #[cfg(aktor_browser)]
    closing: Closing,
}

#[cfg(aktor_browser)]
#[derive(Default)]
enum Closing {
    #[default]
    Unchecked,
    Waiting(Pin<Box<dyn Future<Output = ()> + Send>>),
    Closed,
}

#[derive(Default)]
pub struct Turn {
    waiters: Vec<Weak<CallWaiter>>,
    loss: Loss,
    #[cfg(aktor_dedicated)]
    blocked: bool,
    #[cfg(all(aktor_dedicated, panic = "unwind"))]
    ending: bool,
}

#[derive(Default)]
enum Loss {
    Outside,
    #[default]
    Wait,
    #[cfg(aktor_shared_group)]
    Limited,
    #[cfg(aktor_shared_group)]
    Answer,
    #[cfg(aktor_shared_group)]
    Answered,
}

std::thread_local! {
    static CURRENT: RefCell<ManuallyDrop<Turn>> = const {
        RefCell::new(ManuallyDrop::new(Turn {
            waiters: Vec::new(),
            loss: Loss::Outside,
            #[cfg(aktor_dedicated)]
            blocked: false,
            #[cfg(all(aktor_dedicated, panic = "unwind"))]
            ending: false,
        }))
    };
}

impl DeadCall {
    pub fn call(&self) -> &'static str {
        self.operation.name
    }

    pub fn new(operation: AktorOperation) -> Self {
        Self {
            operation,
            waiter: None,
            #[cfg(any(aktor_dedicated, aktor_browser))]
            closing: Default::default(),
        }
    }

    pub fn fresh(&self) -> Self {
        Self::new(self.operation)
    }

    pub fn pending<T>(&mut self, cx: &Context<'_>) -> Poll<T> {
        self.listen(cx);
        Poll::Pending
    }

    fn listen(&mut self, cx: &Context<'_>) {
        let skip_registration = CURRENT.with_borrow_mut(|turn| match turn.loss {
            Loss::Outside => true,
            #[cfg(aktor_shared_group)]
            Loss::Limited => true,
            Loss::Wait => false,
            #[cfg(aktor_shared_group)]
            Loss::Answer => {
                turn.loss = Loss::Answered;
                true
            }
            #[cfg(aktor_shared_group)]
            Loss::Answered => true,
        });
        if skip_registration {
            self.waiter = None;
            return;
        }

        let register = || {
            Arc::new(CallWaiter {
                operation: self.operation,
                wake: StoredWaker::of(cx),
                #[cfg(all(any(aktor_dedicated, aktor_browser_threads), panic = "unwind"))]
                stop: crate::work::WokenAtStop::register(cx),
                #[cfg(all(aktor_dedicated, panic = "unwind"))]
                actor: BlockedActor::register(&mut Context::from_waker(cx.waker())),
            })
        };
        let waiter = self.waiter.get_or_insert_with(register);
        if !waiter.wake.is(cx.waker()) {
            *waiter = register();
        }

        #[cfg(all(any(aktor_dedicated, aktor_browser_threads), panic = "unwind"))]
        if waiter.stop.as_ref().is_some_and(|stop| stop.is_stopping()) {
            crate::panic::resume(Box::new(crate::work::NoAnswer));
        }
        #[cfg(all(aktor_dedicated, panic = "unwind"))]
        if waiter
            .actor
            .as_ref()
            .is_some_and(|actor| actor.kill.is_stopping())
        {
            crate::panic::resume(Box::new(crate::work::NoAnswer));
        }

        let weak = Arc::downgrade(waiter);

        CURRENT.with_borrow_mut(|turn| {
            turn.waiters.retain(|entry| entry.strong_count() != 0);
            if !turn.waiters.iter().any(|entry| entry.ptr_eq(&weak)) {
                turn.waiters.push(weak);
            }
        });
    }

    #[cfg(aktor_shared_group)]
    pub fn pending_in_group<T>(
        &mut self,
        cx: &mut Context<'_>,
        runner: Option<(&crate::AktorKillSwitch, &str)>,
    ) -> Poll<T> {
        if let Some((group, name)) = runner {
            self.check_runner(cx, group, name);
        }

        self.pending(cx)
    }

    #[cfg(aktor_shared_group)]
    fn check_runner(&mut self, cx: &mut Context<'_>, group: &crate::AktorKillSwitch, name: &str) {
        let answering = Turn::answers_loss();
        #[cfg(aktor_works)]
        let answering =
            answering || crate::work::Work::current().is_some_and(|work| work.is_in(group));
        #[cfg(aktor_threads)]
        let answering = answering || crate::owner_tasks::inside_group(group);

        if !answering && self.runner_closed(cx, group) {
            panic!(
                "Cannot call {name:?}. Sibling handles only live as long as their runner. Outside the runner, use the handle returned by `aktor_start`."
            );
        }
    }

    #[cfg(aktor_threads)]
    pub fn waiting_in_group<T>(
        &mut self,
        cx: &mut Context<'_>,
        runner: Option<(&crate::AktorKillSwitch, &str)>,
    ) -> Poll<T> {
        if runner.is_some_and(|(group, _)| self.runner_closed(cx, group)) {
            return self.pending_in_group(cx, runner);
        }

        Poll::Pending
    }

    #[cfg(aktor_dedicated)]
    pub fn runner_closed(&mut self, cx: &mut Context<'_>, group: &crate::AktorKillSwitch) -> bool {
        group.runner_closed(&mut self.closing, cx.waker())
    }

    #[cfg(aktor_browser)]
    pub fn runner_closed(&mut self, cx: &mut Context<'_>, group: &crate::AktorKillSwitch) -> bool {
        if let Closing::Unchecked = self.closing {
            self.closing = Closing::Waiting(Box::pin(group.completion()));
        }

        if let Closing::Waiting(completed) = &mut self.closing
            && completed.as_mut().poll(cx).is_ready()
        {
            self.closing = Closing::Closed;
        }

        match self.closing {
            Closing::Closed => true,
            Closing::Waiting(_) | Closing::Unchecked => false,
        }
    }
}

pub fn end_timeout(operation: AktorOperation) -> String {
    format!(
        "`end` exceeded the shutdown deadline waiting for {} at {} after the dependency closed",
        operation.name, operation.caller
    )
}

impl Turn {
    #[cfg(any(aktor_shared_group, feature = "bevy"))]
    pub fn answers_loss() -> bool {
        CURRENT.with_borrow(|turn| match turn.loss {
            #[cfg(aktor_shared_group)]
            Loss::Answer | Loss::Answered => true,
            Loss::Outside | Loss::Wait => false,
            #[cfg(aktor_shared_group)]
            Loss::Limited => false,
        })
    }

    #[cfg(aktor_dedicated)]
    pub fn is_blocked() -> bool {
        CURRENT.with_borrow(|turn| turn.blocked)
    }

    pub fn poll_end<F: Future>(
        &mut self,
        cx: &mut Context<'_>,
        mut end: Pin<&mut F>,
    ) -> Poll<F::Output> {
        #[cfg(all(aktor_dedicated, panic = "unwind"))]
        {
            self.ending = true;
        }
        let progress = self.poll(|| end.as_mut().poll(cx));
        if progress.is_ready() || self.waiters.is_empty() {
            return progress;
        }

        // After a timeout on `&mut reply` the reply is alive but `end` may be waiting
        // for something else. Recheck its own waits without waking nested tasks.
        let mut recheck = false;
        self.waiters.retain(|entry| {
            let Some(wait) = entry.upgrade() else {
                return false;
            };
            let direct = wait.wake.is(cx.waker());
            recheck |= direct;
            !direct
        });

        if recheck {
            self.poll(|| end.poll(cx))
        } else {
            Poll::Pending
        }
    }

    pub fn waiting(&self) -> Option<AktorOperation> {
        self.waiters
            .iter()
            .find_map(Weak::upgrade)
            .map(|wait| wait.operation)
    }

    #[inline]
    pub fn poll<T>(&mut self, call: impl FnOnce() -> T) -> T {
        struct Restore<'a>(&'a mut Turn);
        impl Drop for Restore<'_> {
            #[inline]
            fn drop(&mut self) {
                CURRENT.with_borrow_mut(|current| core::mem::swap(&mut **current, self.0));
            }
        }

        CURRENT.with_borrow_mut(|current| core::mem::swap(&mut **current, self));
        let _restore = Restore(self);

        call()
    }
}

#[cfg(aktor_dedicated)]
pub fn blocks() -> impl Drop {
    struct Blocked(bool);
    impl Drop for Blocked {
        fn drop(&mut self) {
            CURRENT.with_borrow_mut(|turn| turn.blocked = self.0);
        }
    }

    Blocked(CURRENT.with_borrow_mut(|turn| core::mem::replace(&mut turn.blocked, true)))
}

#[cfg(any(
    aktor_dedicated,
    feature = "bevy",
    feature = "local",
    aktor_worker_server
))]
#[inline]
pub fn poll_turn<F: Future + ?Sized>(
    cx: &mut Context<'_>,
    mut call: Pin<&mut F>,
    turn: &mut Turn,
    stopping: impl FnOnce() -> bool,
) -> Poll<Option<F::Output>> {
    #[cold]
    fn wake_waiters(turn: &mut Turn) {
        // Wake the inner wakers, or select and FuturesUnordered don't poll their live branches after a timeout.
        for entry in turn.waiters.drain(..) {
            if let Some(wait) = entry.upgrade() {
                wait.wake.wake_by_ref(report_waker_panic);
            }
        }
    }

    if let Poll::Ready(output) = turn.poll(|| call.as_mut().poll(cx)) {
        return Poll::Ready(Some(output));
    }
    if turn.waiters.is_empty() || !stopping() {
        return Poll::Pending;
    }

    wake_waiters(turn);
    match turn.poll(|| call.poll(cx)) {
        Poll::Ready(output) => Poll::Ready(Some(output)),
        Poll::Pending if turn.waiters.iter().any(|entry| entry.strong_count() != 0) => {
            Poll::Ready(None)
        }
        Poll::Pending => Poll::Pending,
    }
}

#[cfg(aktor_shared_group)]
struct Restore(Option<Loss>);
#[cfg(aktor_shared_group)]
impl Drop for Restore {
    #[inline]
    fn drop(&mut self) {
        if let Some(outer) = self.0.take() {
            swap_loss(outer);
        }
    }
}

#[cfg(aktor_shared_group)]
pub fn poll_limited<T>(poll: impl FnOnce() -> Poll<T>) -> Poll<T> {
    let _outer = Restore(match swap_loss(Loss::Limited) {
        Loss::Outside => {
            swap_loss(Loss::Outside);
            None
        }
        outer => Some(outer),
    });
    poll()
}

#[cfg(aktor_shared_group)]
pub fn poll_answer<T>(poll: impl FnOnce() -> Poll<T>) -> Poll<Option<T>> {
    let mut outer = Restore(Some(swap_loss(Loss::Answer)));
    let polled = poll();
    let loss = outer.0.take().map(swap_loss);

    match (polled, loss) {
        (Poll::Ready(value), _) => Poll::Ready(Some(value)),
        (Poll::Pending, Some(Loss::Answered)) => Poll::Ready(None),
        (Poll::Pending, _) => Poll::Pending,
    }
}

#[cfg(aktor_shared_group)]
#[inline]
fn swap_loss(loss: Loss) -> Loss {
    CURRENT.with_borrow_mut(|turn| core::mem::replace(&mut turn.loss, loss))
}
