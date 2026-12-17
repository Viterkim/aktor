use crate::waker;
use core::{
    cell::RefCell,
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

#[derive(Default)]
pub struct DeadCall {
    wake: Option<Arc<Waker>>,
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
    waits: Vec<Weak<Waker>>,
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
    pub fn pending<T>(&mut self, cx: &Context<'_>) -> Poll<T> {
        if CURRENT.with_borrow(|turn| matches!(turn.loss, Loss::Outside)) {
            self.wake = None;
            return Poll::Pending;
        }

        let slot = self
            .wake
            .get_or_insert_with(|| Arc::new(cx.waker().clone()));
        if !waker::same(slot, cx.waker()) {
            *slot = Arc::new(cx.waker().clone());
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
                    "Cannot call {name:?}. Sibling handles only live as long as their runner. Use the handle from aktor_run outside it."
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

impl Turn {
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
    all(
        any(feature = "std_thread", feature = "tokio"),
        not(target_family = "wasm")
    ),
    feature = "bevy",
    feature = "local",
    all(
        feature = "wasm_browser_worker_server",
        target_family = "wasm",
        target_os = "unknown"
    )
))]
#[inline]
pub fn poll_turn<F: core::future::Future>(
    cx: &mut Context<'_>,
    mut call: core::pin::Pin<&mut F>,
    turn: &mut Turn,
    stopping: impl FnOnce() -> bool,
) -> Poll<Option<F::Output>> {
    #[cold]
    fn wake_waiters(turn: &mut Turn) {
        // Wake inner wakers so select and FuturesUnordered still poll live branches after a timeout.
        for entry in turn.waits.drain(..) {
            if let Some(wake) = entry.upgrade() {
                wake.wake_by_ref();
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
