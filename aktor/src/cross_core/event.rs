use super::*;
#[cfg(feature = "std")]
use crate::local::panic::{Payload, wake_each};
use alloc::collections::BTreeMap;
use core::task::{Context, Waker};

type Waiter = Weak<Lock<Option<Waker>>>;

#[derive(Default)]
struct Waiters {
    first: Option<Waiter>,
    rest: BTreeMap<usize, Waiter>,
}

pub struct Event {
    waiters: Lock<Waiters>,
}
impl Default for Event {
    fn default() -> Self {
        Self {
            waiters: Mutex::new(RefCell::new(Waiters::default())),
        }
    }
}
impl Event {
    pub fn listen(event: &Arc<Self>) -> Listener {
        Listener {
            event: event.clone(),
            waker: Arc::new(Mutex::new(RefCell::new(None))),
        }
    }

    /// Wakes everyone waiting, each on its own, see `wake_each`. A panicking waker goes to
    /// `record`, so whoever wakes an event has to say whose report it lands in.
    #[cfg(feature = "std")]
    pub fn notify(&self, record: impl FnMut(&Payload)) {
        wake_each(self.take(), record);
    }

    /// Without std a panic can't be caught, there's nothing to hand anyone.
    #[cfg(not(feature = "std"))]
    pub fn notify(&self) {
        for waker in self.take() {
            waker.wake();
        }
    }

    fn take(&self) -> impl Iterator<Item = Waker> + use<> {
        let waiters = self
            .waiters
            .lock(|waiters| core::mem::take(&mut *waiters.borrow_mut()));

        waiters
            .first
            .into_iter()
            .chain(waiters.rest.into_values())
            .filter_map(|waiter| waiter.upgrade()?.lock(|waker| waker.borrow_mut().take()))
    }
}

pub struct Listener {
    event: Arc<Event>,
    waker: Arc<Lock<Option<Waker>>>,
}
impl Listener {
    pub fn register(&self, cx: &Context<'_>) {
        if self.waker.lock(|waker| {
            waker
                .borrow()
                .as_ref()
                .is_some_and(|wake| wake.will_wake(cx.waker()))
        }) {
            return;
        }

        let replacement = cx.waker().clone();
        let previous = self.event.waiters.lock(|waiters| {
            let previous = self
                .waker
                .lock(|waker| waker.borrow_mut().replace(replacement));
            if previous.is_none() {
                let mut waiters = waiters.borrow_mut();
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
        self.event.waiters.lock(|waiters| {
            let mut waiters = waiters.borrow_mut();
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
    use core::{future::Future, pin::Pin};

    #[test]
    fn dropped_replies_remove_waiters() {
        let (actor, _owner) = channel::<()>(1000).unwrap();
        let mut replies = Vec::new();
        let mut cx = Context::from_waker(Waker::noop());
        for _ in 0..1000 {
            let call = Request::new(
                &actor,
                Operation::INTERVAL,
                Box::new(request::ReadBody(async |_: &(), ()| {})),
                (),
            );
            let core::task::Poll::Ready(Ok(mut reply)) = core::pin::pin!(call.send()).poll(&mut cx)
            else {
                panic!("request did not fit");
            };
            assert!(Pin::new(&mut reply).poll(&mut cx).is_pending());
            replies.push(reply);
        }

        drop(replies);
        actor.inner.status.changed.waiters.lock(|waiters| {
            let waiters = waiters.borrow();
            assert!(waiters.first.is_none() && waiters.rest.is_empty());
        });
    }
}
