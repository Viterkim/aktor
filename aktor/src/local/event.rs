use alloc::{
    rc::{Rc, Weak},
    vec::Vec,
};
use core::{
    cell::{Cell, RefCell},
    task::{Context, Waker},
};
#[cfg(feature = "std")]
use {
    super::panic::{Payload, wake_each},
    crate::panic::dispose_secondary,
};

/// Only a call's answer wakes through here. It settles from the call's destructor, which holds
/// no owner to record to, so a panic while unwinding is lost like `Message::drop`'s.
pub(crate) fn wake(waker: Waker) {
    #[cfg(feature = "std")]
    if std::thread::panicking() {
        if let Err(payload) =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| waker.wake()))
        {
            dispose_secondary(payload);
        }
        return;
    }

    waker.wake();
}

struct Waiter {
    waker: RefCell<Option<Waker>>,
    index: Cell<usize>,
}

#[derive(Default)]
pub struct Event {
    waiters: RefCell<Vec<Weak<Waiter>>>,
}
impl Event {
    pub fn listen(&self) -> Listener<'_> {
        let mut waiters = self.waiters.borrow_mut();
        let waiter = Rc::new(Waiter {
            waker: RefCell::new(None),
            index: Cell::new(waiters.len()),
        });

        waiters.push(Rc::downgrade(&waiter));

        Listener {
            event: self,
            waiter,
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
        let waiters = self.waiters.borrow();
        let mut ready = waiters
            .iter()
            .filter_map(Weak::upgrade)
            .filter_map(|waiter| waiter.waker.borrow_mut().take());

        ready.next().into_iter().chain(ready.collect::<Vec<_>>())
    }
}

pub struct Listener<'a> {
    event: &'a Event,
    waiter: Rc<Waiter>,
}
impl Listener<'_> {
    pub fn register(&self, context: &Context<'_>) {
        register(&self.waiter.waker, context.waker());
    }
}
impl Drop for Listener<'_> {
    fn drop(&mut self) {
        let mut waiters = self.event.waiters.borrow_mut();
        let index = self.waiter.index.get();
        debug_assert!(waiters[index].as_ptr() == Rc::as_ptr(&self.waiter));

        waiters.swap_remove(index);
        if let Some(moved) = waiters.get(index).and_then(Weak::upgrade) {
            moved.index.set(index);
        }
    }
}

pub fn register(slot: &RefCell<Option<Waker>>, wake: &Waker) -> bool {
    if slot
        .borrow()
        .as_ref()
        .is_some_and(|old| old.will_wake(wake))
    {
        return false;
    }

    let old = slot.replace(Some(wake.clone()));
    drop(old);
    true
}

#[cfg(all(test, feature = "std"))]
mod tests {
    use super::*;
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    use std::task::Wake;

    struct Count(AtomicUsize);
    impl Wake for Count {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    #[test]
    fn swap_remove_keeps_waiter_indices() {
        let event = Event::default();
        let counts: Vec<_> = (0..5)
            .map(|_| Arc::new(Count(AtomicUsize::new(0))))
            .collect();
        let mut listeners: Vec<_> = counts
            .iter()
            .map(|count| {
                let listener = event.listen();
                let waker = Waker::from(count.clone());
                listener.register(&Context::from_waker(&waker));
                listener
            })
            .collect();

        listeners.remove(0);
        listeners.remove(1);
        listeners.pop();

        event.notify(|_| unreachable!("counting wakers don't panic"));

        assert_eq!(counts[0].0.load(Ordering::Relaxed), 0);
        assert_eq!(counts[1].0.load(Ordering::Relaxed), 1);
        assert_eq!(counts[2].0.load(Ordering::Relaxed), 0);
        assert_eq!(counts[3].0.load(Ordering::Relaxed), 1);
        assert_eq!(counts[4].0.load(Ordering::Relaxed), 0);
        drop(listeners);
        assert!(event.waiters.borrow().is_empty());
    }
}
