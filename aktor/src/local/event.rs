pub use crate::waker::yield_once as yield_now;
use crate::waker::{Payload, StoredWaker, wake_all};
use alloc::{
    rc::{Rc, Weak},
    vec::Vec,
};
use core::{
    cell::{Cell, RefCell},
    task::{Context, Waker},
};

struct Waiter {
    waker: RefCell<StoredWaker>,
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
            waker: RefCell::default(),
            index: Cell::new(waiters.len()),
        });

        waiters.push(Rc::downgrade(&waiter));

        Listener {
            event: self,
            waiter,
        }
    }

    pub fn notify(&self, caught: impl FnMut(Payload)) {
        wake_all(self.take(), caught);
    }

    fn take(&self) -> impl Iterator<Item = StoredWaker> + use<> {
        let waiters = self.waiters.borrow();
        let mut ready = waiters
            .iter()
            .filter_map(Weak::upgrade)
            .map(|waiter| waiter.waker.take())
            .filter(|waker| !waker.is_empty());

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

pub fn register(slot: &RefCell<StoredWaker>, wake: &Waker) {
    if slot.borrow().is(wake) {
        return;
    }

    let old = slot.replace(StoredWaker::from(wake.clone()));
    drop(old);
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

        let wakes: Vec<_> = counts
            .iter()
            .map(|count| count.0.load(Ordering::Relaxed))
            .collect();
        assert_eq!(wakes, [0, 1, 0, 1, 0]);

        drop(listeners);
        assert!(event.waiters.borrow().is_empty());
    }
}
