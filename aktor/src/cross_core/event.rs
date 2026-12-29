use super::*;
use crate::waker::wake_all;
use alloc::collections::BTreeMap;
use core::task::Context;

#[derive(Default)]
struct Waiters {
    first: Option<Weak<Waiter>>,
    rest: BTreeMap<usize, Weak<Waiter>>,
}

pub struct Event {
    waiters: Lock<Waiters>,
}
impl Default for Event {
    fn default() -> Self {
        Self {
            waiters: lock::new(Waiters::default()),
        }
    }
}
impl Event {
    pub fn listen(event: &Arc<Self>) -> Listener {
        Listener {
            event: event.clone(),
            waker: Arc::new(Waiter::default()),
        }
    }

    pub fn notify(&self, caught: impl FnMut(Payload)) {
        let waiters = lock::with(&self.waiters, core::mem::take);
        let wakers = waiters
            .first
            .into_iter()
            .chain(waiters.rest.into_values())
            .filter_map(|waiter| Some(waiter.upgrade()?.take()));

        wake_all(wakers, caught);
    }
}

pub struct Listener {
    event: Arc<Event>,
    waker: Arc<Waiter>,
}
impl Listener {
    pub fn register(&self, cx: &Context<'_>) {
        let Some(replacement) = self.waker.replacement(cx) else {
            return;
        };

        let previous = lock::with(&self.event.waiters, |waiters| {
            let previous = self.waker.replace(replacement);
            if previous.is_empty() {
                let waiter = Arc::downgrade(&self.waker);
                if waiters.first.is_none() {
                    waiters.first = Some(waiter);
                } else {
                    waiters.rest.insert(waiter.as_ptr() as usize, waiter);
                }
            }
            previous
        });

        drop(previous);
    }
}
impl Drop for Listener {
    fn drop(&mut self) {
        let id = Arc::as_ptr(&self.waker);
        lock::with(&self.event.waiters, |waiters| {
            if waiters
                .first
                .as_ref()
                .is_some_and(|first| first.as_ptr() == id)
            {
                waiters.first = waiters.rest.pop_first().map(|(_, waiter)| waiter);
            } else {
                waiters.rest.remove(&(id as usize));
            }
        });
    }
}

#[cfg(all(test, feature = "std"))]
mod tests {
    use super::*;
    use core::{future::Future, pin::Pin, task::Waker};

    #[test]
    fn dropped_replies_remove_waiters() {
        let (actor, _owner) = channel::<()>(1000, None);
        let mut replies = Vec::new();
        let mut cx = Context::from_waker(Waker::noop());
        for _ in 0..1000 {
            let call = AktorCrossCoreRequest::new(
                &actor,
                AktorOperation::INTERVAL,
                async |_: &mut (), ()| {},
                (),
            );
            let mut reply = call.push();
            assert!(Pin::new(&mut reply).poll(&mut cx).is_pending());
            replies.push(reply);
        }

        drop(replies);
        lock::with(&actor.inner.status.changed.waiters, |waiters| {
            assert!(waiters.first.is_none() && waiters.rest.is_empty());
        });
    }
}
