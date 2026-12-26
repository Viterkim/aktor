use super::Theirs;
use core::{
    future::Future,
    pin::Pin,
    sync::atomic::{AtomicBool, Ordering},
    task::{Context, Poll, Waker},
};
use std::{sync::Arc, task::Wake};

// An owner looks at its stop signal on every poll but it only fires once. This leaves the future alone until that
// future is what woke us.
pub struct Quiet<F> {
    future: Option<F>,
    armed: Option<Arc<Armed>>,
}
impl<F: Future + Unpin> Quiet<F> {
    pub fn new(future: F) -> Self {
        Self {
            future: Some(future),
            armed: None,
        }
    }

    /// Ready once, then pending forever.
    #[inline]
    pub fn poll(&mut self, cx: &Context<'_>) -> Poll<F::Output> {
        if let Some(armed) = &self.armed
            && !armed.woken.load(Ordering::Acquire)
            && armed.owner.is(cx.waker())
        {
            return Poll::Pending;
        }

        self.look(cx)
    }

    #[inline(never)]
    fn look(&mut self, cx: &Context<'_>) -> Poll<F::Output> {
        let Some(future) = &mut self.future else {
            return Poll::Pending;
        };

        let armed = Arc::new(Armed {
            owner: Theirs::of(cx),
            woken: AtomicBool::new(false),
        });
        let wake = Waker::from(armed.clone());
        self.armed = Some(armed);

        let polled = Pin::new(future).poll(&mut Context::from_waker(&wake));
        if polled.is_ready() {
            self.future = None;
        }
        polled
    }
}

struct Armed {
    owner: Theirs,
    woken: AtomicBool,
}
impl Wake for Armed {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.woken.store(true, Ordering::Release);
        self.owner.pass_on();
    }
}
