use super::*;
use core::{
    future::poll_fn,
    task::{Context, Poll, Waker},
    time::Duration,
};

pub type Call = (u64, std::borrow::Cow<'static, str>, Payload<'static>);

/// Only the serve loop waits on this, so it needs one waker.
#[derive(Default)]
pub struct Inbox {
    calls: RefCell<VecDeque<Call>>,
    closed: Cell<bool>,
    deadline: Cell<Option<u128>>,
    waker: RefCell<Option<Waker>>,
}
impl Inbox {
    pub fn push(&self, call: Call) -> Result<(), WorkerCause> {
        if self.closed.get() || self.deadline.get().is_some() {
            return Err(WorkerCause::Closed);
        }

        let mut calls = self.calls.borrow_mut();
        calls.push_back(call);
        let first = calls.len() == 1;
        drop(calls);

        if first {
            self.wake();
        }
        Ok(())
    }

    pub fn pop(&self) -> Option<Call> {
        self.calls.borrow_mut().pop_front()
    }

    pub fn withdraw(&self, id: u64) -> bool {
        let mut calls = self.calls.borrow_mut();
        let at = calls.iter().position(|(call, ..)| *call == id);

        at.and_then(|at| calls.remove(at)).is_some()
    }

    pub fn close(&self) {
        self.closed.set(true);
    }

    pub fn stop_at(&self, deadline_ns: u128) {
        self.deadline.set(Some(deadline_ns));
        self.wake();
    }

    pub fn is_stopping(&self) -> bool {
        self.deadline.get().is_some()
    }

    pub fn listen(&self, cx: &Context<'_>) {
        let mut waker = self.waker.borrow_mut();

        match &mut *waker {
            Some(waker) => waker.clone_from(cx.waker()),
            None => *waker = Some(cx.waker().clone()),
        }
    }

    pub fn wake(&self) {
        if let Some(waker) = &*self.waker.borrow() {
            waker.wake_by_ref();
        }
    }

    pub async fn stopping(&self) -> u128 {
        poll_fn(|cx| {
            self.listen(cx);
            self.deadline.get().map_or(Poll::Pending, Poll::Ready)
        })
        .await
    }

    pub async fn cut(&self) {
        loop {
            let deadline = self.stopping().await;
            let now = crate::group::Instant::now();
            let remaining = deadline.saturating_sub(now.as_nanos());
            let remaining = Duration::from_nanos(u64::try_from(remaining).unwrap_or(u64::MAX));
            let wait = crate::group::shutdown::sleep_until(crate::group::shutdown_deadline(
                now, remaining,
            ));
            let moved = poll_fn(|cx| {
                self.listen(cx);

                if self.deadline.get() == Some(deadline) {
                    Poll::Pending
                } else {
                    Poll::Ready(())
                }
            });

            tokio::select! {
                biased;
                () = moved => {},
                () = wait => return,
            }
        }
    }

    pub fn deadline_passed(&self) -> bool {
        self.deadline
            .get()
            .is_some_and(|deadline| crate::group::Instant::now().as_nanos() >= deadline)
    }
}
