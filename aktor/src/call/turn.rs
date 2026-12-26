use crate::{
    AktorOperation,
    waker::{Theirs, at_hand},
};
use core::{
    cell::RefCell,
    future::Future,
    mem::ManuallyDrop,
    pin::Pin,
    task::{Context, Poll},
};
use std::sync::{Arc, Weak};

struct Wait {
    operation: AktorOperation,
    wake: Theirs,
    #[cfg(all(any(aktor_dedicated, aktor_browser_threads), panic = "unwind"))]
    stop: Option<crate::work::WokenAtStop>,
}

pub struct DeadCall {
    operation: AktorOperation,
    wake: Option<Arc<Wait>>,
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
    Waiting(core::pin::Pin<Box<dyn core::future::Future<Output = ()> + Send>>),
    Closed,
}

#[derive(Default)]
pub struct Turn {
    waits: Vec<Weak<Wait>>,
    loss: Loss,
    pub quit: bool,
}

#[derive(Default)]
enum Loss {
    Outside,
    #[default]
    Wait,
    #[cfg(aktor_dedicated)]
    Limited,
    #[cfg(aktor_shared_group)]
    Answer,
    #[cfg(aktor_shared_group)]
    Answered {
        quit: bool,
    },
}

std::thread_local! {
    // `ManuallyDrop` because with a destructor every access would check that it's registered first.
    static CURRENT: RefCell<ManuallyDrop<Turn>> = const {
        RefCell::new(ManuallyDrop::new(Turn { waits: Vec::new(), loss: Loss::Outside, quit: false }))
    };
}

impl DeadCall {
    pub fn call(&self) -> &'static str {
        self.operation.name
    }

    pub fn new(operation: AktorOperation) -> Self {
        Self {
            operation,
            wake: None,
            #[cfg(any(aktor_dedicated, aktor_browser))]
            closing: Default::default(),
        }
    }

    pub fn fresh(&self) -> Self {
        Self::new(self.operation)
    }

    pub fn pending<T>(&mut self, cx: &Context<'_>) -> Poll<T> {
        let nobody_waits = CURRENT.with_borrow_mut(|turn| match turn.loss {
            Loss::Outside => true,
            #[cfg(aktor_dedicated)]
            Loss::Limited => true,
            Loss::Wait => false,
            #[cfg(aktor_shared_group)]
            Loss::Answer => {
                turn.loss = Loss::Answered { quit: false };
                true
            }
            #[cfg(aktor_shared_group)]
            Loss::Answered { .. } => true,
        });
        if nobody_waits {
            self.wake = None;
            return Poll::Pending;
        }

        let wait = || {
            Arc::new(Wait {
                operation: self.operation,
                wake: Theirs::of(cx),
                #[cfg(all(any(aktor_dedicated, aktor_browser_threads), panic = "unwind"))]
                stop: crate::work::WokenAtStop::here(cx),
            })
        };
        let slot = self.wake.get_or_insert_with(wait);
        if !slot.wake.is(cx.waker()) {
            *slot = wait();
        }

        // The body of a thread blocks in this future, so nobody can drop it at a stop. It has to unwind from in here.
        #[cfg(all(any(aktor_dedicated, aktor_browser_threads), panic = "unwind"))]
        if slot.stop.as_ref().is_some_and(|stop| stop.is_stopping()) {
            crate::panic::resume(Box::new(crate::work::NoAnswer));
        }
        let wake = Arc::downgrade(slot);

        CURRENT.with_borrow_mut(|turn| {
            turn.waits.retain(|entry| entry.strong_count() != 0);
            if !turn.waits.iter().any(|entry| entry.ptr_eq(&wake)) {
                turn.waits.push(wake);
            }
        });
        Poll::Pending
    }
    #[cfg(aktor_shared_group)]
    pub fn pending_in_group<T>(
        &mut self,
        cx: &mut Context<'_>,
        runner: Option<(&crate::AktorKillSwitch, &str)>,
    ) -> Poll<T> {
        if let Some((group, name)) = runner {
            let answering = Turn::answers_loss();
            if answering && group.closed_by_quit() {
                Turn::mark_quit();
            }
            #[cfg(aktor_works)]
            let answering =
                answering || crate::work::Work::current().is_some_and(|work| work.is_in(group));
            #[cfg(aktor_threads)]
            let answering = answering || crate::owner_tasks::inside_group(group);

            if !answering && self.runner_closed(cx, group) {
                panic!(
                    "Cannot call {name:?}. Sibling handles only live as long as their runner. Use the handle you got from start outside it."
                );
            }
        }

        self.pending(cx)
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
        "end ran out of grace waiting for {} at {} because its dependency closed",
        operation.name, operation.caller
    )
}

impl Turn {
    // Outside an actor nobody reads `quit`, and it would stay on that thread forever.
    pub fn mark_quit() {
        CURRENT.with_borrow_mut(|turn| match turn.loss {
            Loss::Outside => {}
            Loss::Wait => turn.quit = true,
            #[cfg(aktor_dedicated)]
            Loss::Limited => turn.quit = true,
            #[cfg(aktor_shared_group)]
            Loss::Answer | Loss::Answered { .. } => turn.loss = Loss::Answered { quit: true },
        });
    }

    #[cfg(any(aktor_shared_group, feature = "bevy"))]
    pub fn answers_loss() -> bool {
        CURRENT.with_borrow(|turn| match turn.loss {
            #[cfg(aktor_shared_group)]
            Loss::Answer | Loss::Answered { .. } => true,
            Loss::Outside | Loss::Wait => false,
            #[cfg(aktor_dedicated)]
            Loss::Limited => false,
        })
    }

    pub fn got_quit() -> bool {
        CURRENT.with_borrow(|turn| turn.quit)
    }

    pub fn poll_end<F: Future>(
        &mut self,
        cx: &mut Context<'_>,
        mut end: Pin<&mut F>,
    ) -> Poll<F::Output> {
        let progress = self.poll(|| end.as_mut().poll(cx));
        if progress.is_ready() || self.waits.is_empty() {
            return progress;
        }

        // A borrowed reply can outlive a timeout. Look at the direct waits again without waking nested tasks.
        let mut recheck = false;
        self.waits.retain(|entry| {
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
        self.waits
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
        for entry in turn.waits.drain(..) {
            if let Some(wait) = entry.upgrade() {
                wait.wake.wake_by_ref(at_hand);
            }
        }
    }

    if let Poll::Ready(output) = turn.poll(|| call.as_mut().poll(cx)) {
        return Poll::Ready(Some(output));
    }
    if turn.waits.is_empty() || !stopping() {
        return Poll::Pending;
    }

    wake_waiters(turn);
    match turn.poll(|| call.poll(cx)) {
        Poll::Ready(output) => Poll::Ready(Some(output)),
        Poll::Pending if turn.waits.iter().any(|entry| entry.strong_count() != 0) => {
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

#[cfg(aktor_dedicated)]
pub fn poll_limited<T>(poll: impl FnOnce() -> Poll<T>) -> Poll<T> {
    let _outer = Restore(match swap_loss(Loss::Limited) {
        // Outside an actor nobody reads `quit`, and it would stay on that thread.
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
    let ours = outer.0.take().map(swap_loss);

    match (polled, ours) {
        (Poll::Ready(value), _) => Poll::Ready(Some(value)),
        (Poll::Pending, Some(Loss::Answered { quit })) => {
            if quit {
                Turn::mark_quit();
            }
            Poll::Ready(None)
        }
        (Poll::Pending, _) => Poll::Pending,
    }
}

#[cfg(aktor_shared_group)]
#[inline]
fn swap_loss(loss: Loss) -> Loss {
    CURRENT.with_borrow_mut(|turn| core::mem::replace(&mut turn.loss, loss))
}
