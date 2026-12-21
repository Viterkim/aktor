use crate::{AktorOperation, waker};
use core::{
    cell::RefCell,
    future::Future,
    pin::Pin,
    task::{Context, Poll, Waker},
};
use std::sync::{Arc, Weak};

#[cfg(aktor_main_turn)]
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum ReplyStatus {
    Waiting,
    Lost,
    Taken,
}

struct Wait {
    operation: AktorOperation,
    wake: Waker,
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
}

#[derive(Default)]
enum Loss {
    Outside,
    #[default]
    Wait,
    #[cfg(aktor_shared_group)]
    Answer,
}

std::thread_local! {
    static CURRENT: RefCell<Turn> = const {
        RefCell::new(Turn { waits: Vec::new(), loss: Loss::Outside })
    };
}

impl DeadCall {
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
        if CURRENT.with_borrow(|turn| matches!(turn.loss, Loss::Outside)) {
            self.wake = None;
            return Poll::Pending;
        }

        let wait = || {
            Arc::new(Wait {
                operation: self.operation,
                wake: cx.waker().clone(),
            })
        };
        let slot = self.wake.get_or_insert_with(wait);
        if !waker::same(&slot.wake, cx.waker()) {
            *slot = wait();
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
            let answering = CURRENT.with_borrow(|turn| matches!(turn.loss, Loss::Answer));
            #[cfg(aktor_dedicated)]
            let answering = answering || crate::owner_tasks::inside_group(group);

            if !answering && self.runner_closed(cx, group) {
                panic!(
                    "Cannot call {name:?}. Sibling handles only live as long as their runner. Use the handle you got from start outside it."
                );
            }
        }

        self.pending(cx)
    }

    #[cfg(aktor_dedicated)]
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
    pub fn poll_end<F: Future>(
        &mut self,
        cx: &mut Context<'_>,
        mut end: Pin<&mut F>,
    ) -> Poll<F::Output> {
        let progress = self.poll(|| end.as_mut().poll(cx));
        if progress.is_ready() || self.waits.is_empty() {
            return progress;
        }

        // A timeout can leave a borrowed reply alive. Recheck direct waits without waking nested tasks.
        let mut recheck = false;
        self.waits.retain(|entry| {
            let Some(wait) = entry.upgrade() else {
                return false;
            };
            let direct = waker::same(&wait.wake, cx.waker());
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
    pub fn poll<T>(&mut self, call: impl FnOnce() -> Poll<T>) -> Poll<T> {
        struct Restore<'a>(&'a mut Turn);
        impl Drop for Restore<'_> {
            #[inline]
            fn drop(&mut self) {
                CURRENT.with_borrow_mut(|current| core::mem::swap(current, self.0));
            }
        }

        CURRENT.with_borrow_mut(|current| core::mem::swap(current, self));
        let _restore = Restore(self);

        call()
    }
}

#[cfg(any(
    aktor_dedicated,
    feature = "bevy",
    feature = "local",
    all(
        feature = "wasm_browser_worker_server",
        target_family = "wasm",
        target_os = "unknown"
    )
))]
#[inline]
pub fn poll_turn<F: Future>(
    cx: &mut Context<'_>,
    mut call: Pin<&mut F>,
    turn: &mut Turn,
    stopping: impl FnOnce() -> bool,
) -> Poll<Option<F::Output>> {
    #[cold]
    fn wake_waiters(turn: &mut Turn) {
        // Wake inner wakers so select and FuturesUnordered still poll live branches after a timeout.
        for entry in turn.waits.drain(..) {
            if let Some(wait) = entry.upgrade() {
                wait.wake.wake_by_ref();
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
pub fn poll_answer<T>(poll: impl FnOnce() -> Poll<T>) -> Poll<Option<T>> {
    let mut turn = Turn {
        waits: Vec::new(),
        loss: Loss::Answer,
    };

    match turn.poll(poll) {
        Poll::Ready(value) => Poll::Ready(Some(value)),
        Poll::Pending if turn.waits.iter().any(|wake| wake.strong_count() != 0) => {
            Poll::Ready(None)
        }
        Poll::Pending => Poll::Pending,
    }
}
