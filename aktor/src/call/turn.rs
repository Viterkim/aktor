use core::{
    cell::RefCell,
    task::{Context, Poll, Waker},
};
use std::sync::{Arc, Weak};

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum ReplyStatus {
    Waiting,
    Lost,
    Taken,
}

#[derive(Default)]
pub struct DeadCall {
    wake: Option<Arc<Waker>>,
    #[cfg(any(
        aktor_dedicated,
        all(target_family = "wasm", feature = "wasm_browser_workers")
    ))]
    closing: Closing,
}

#[cfg(any(
    aktor_dedicated,
    all(target_family = "wasm", feature = "wasm_browser_workers")
))]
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
    #[cfg(any(
        aktor_dedicated,
        all(target_family = "wasm", feature = "wasm_browser_workers")
    ))]
    loss: Loss,
}

#[cfg(any(
    aktor_dedicated,
    all(target_family = "wasm", feature = "wasm_browser_workers")
))]
#[derive(Default)]
enum Loss {
    #[default]
    Wait,
    Answer,
}

std::thread_local! {
    static CURRENT: RefCell<Option<Turn>> = const { RefCell::new(None) };
}

impl DeadCall {
    pub fn pending<T>(&mut self, cx: &Context<'_>) -> Poll<T> {
        CURRENT.with_borrow_mut(|current| {
            let Some(turn) = current else {
                self.wake = None;
                return;
            };
            let slot = self
                .wake
                .get_or_insert_with(|| Arc::new(cx.waker().clone()));
            if !slot.will_wake(cx.waker()) {
                *slot = Arc::new(cx.waker().clone());
            }
            let wake = Arc::downgrade(slot);
            turn.waits.retain(|entry| entry.strong_count() != 0);
            if !turn.waits.iter().any(|entry| entry.ptr_eq(&wake)) {
                turn.waits.push(wake);
            }
        });
        Poll::Pending
    }
    #[cfg(any(
        aktor_dedicated,
        all(target_family = "wasm", feature = "wasm_browser_workers")
    ))]
    pub fn pending_in_group<T>(
        &mut self,
        cx: &mut Context<'_>,
        runner: Option<(&crate::AktorKillSwitch, &str)>,
    ) -> Poll<T> {
        if let Some((group, name)) = runner {
            let answering = CURRENT.with_borrow(|current| {
                current.as_ref().is_some_and(|turn| match turn.loss {
                    Loss::Answer => true,
                    Loss::Wait => false,
                })
            });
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

    #[cfg(any(
        aktor_dedicated,
        all(target_family = "wasm", feature = "wasm_browser_workers")
    ))]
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

    #[cfg(any(
        aktor_dedicated,
        all(target_family = "wasm", feature = "wasm_browser_workers")
    ))]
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
    fn poll<T>(&mut self, call: impl FnOnce() -> Poll<T>) -> Poll<T> {
        struct Restore<'a>(&'a mut Turn, Option<Turn>);
        impl Drop for Restore<'_> {
            fn drop(&mut self) {
                *self.0 = CURRENT.replace(self.1.take()).unwrap_or_default();
            }
        }

        let previous = CURRENT.replace(Some(core::mem::take(self)));
        let restore = Restore(self, previous);
        let result = call();
        drop(restore);
        result
    }
}

#[cfg(any(
    all(
        any(feature = "std_thread", feature = "tokio"),
        not(target_family = "wasm")
    ),
    feature = "bevy",
    all(
        feature = "wasm_browser_worker_server",
        target_family = "wasm",
        target_os = "unknown"
    )
))]
pub fn poll_turn<F: core::future::Future>(
    cx: &mut Context<'_>,
    mut call: core::pin::Pin<&mut F>,
    turn: &mut Turn,
    stopping: impl FnOnce() -> bool,
) -> Poll<Option<F::Output>> {
    if let Poll::Ready(output) = turn.poll(|| call.as_mut().poll(cx)) {
        return Poll::Ready(Some(output));
    }
    if turn.waits.is_empty() || !stopping() {
        return Poll::Pending;
    }

    // A timeout may have returned while its borrowed reply is still alive. Wake the inner
    // wakers so select and FuturesUnordered also poll the branches they're still waiting on.
    for entry in turn.waits.drain(..) {
        if let Some(wake) = entry.upgrade() {
            wake.wake_by_ref();
        }
    }
    match turn.poll(|| call.poll(cx)) {
        Poll::Ready(output) => Poll::Ready(Some(output)),
        Poll::Pending if turn.waits.iter().any(|entry| entry.strong_count() != 0) => {
            Poll::Ready(None)
        }
        Poll::Pending => Poll::Pending,
    }
}

#[cfg(any(
    all(
        any(feature = "tokio", feature = "std_thread"),
        not(target_family = "wasm")
    ),
    all(target_family = "wasm", feature = "wasm_browser_workers")
))]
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
