use alloc::{boxed::Box, collections::BTreeMap};
use core::{
    any::Any,
    cell::RefCell,
    marker::PhantomData,
    sync::atomic::{AtomicU32, Ordering},
};

std::thread_local! {
    static KEPT: RefCell<BTreeMap<u32, Box<dyn Any>>> = const { RefCell::new(BTreeMap::new()) };
}

/// The value stays on the thread that made it, every other thread gets `None`.
pub struct Kept<T> {
    key: u32,
    value: PhantomData<fn() -> T>,
}
impl<T: 'static> Kept<T> {
    pub fn new(value: T) -> Self {
        static NEXT: AtomicU32 = AtomicU32::new(0);
        let key = NEXT.fetch_add(1, Ordering::Relaxed);
        KEPT.with_borrow_mut(|kept| kept.insert(key, Box::new(value)));

        Self {
            key,
            value: PhantomData,
        }
    }

    pub fn take(&self) -> Option<T> {
        let value = remove(self.key)?.downcast().ok()?;
        Some(*value)
    }

    pub fn with<R>(&self, run: impl FnOnce(&mut T) -> R) -> Option<R> {
        // Out of the map while it runs, because `run` can make a `Kept` of its own.
        let mut value = remove(self.key)?;
        let ran = run(value.downcast_mut()?);

        KEPT.with_borrow_mut(|kept| kept.insert(self.key, value));
        Some(ran)
    }
}
impl<T> Drop for Kept<T> {
    fn drop(&mut self) {
        drop(remove(self.key));
    }
}

#[cfg(all(aktor_works, not(feature = "bevy")))]
pub fn stays(callback: impl FnOnce() + 'static) -> impl FnOnce() + Send + 'static {
    let kept = Kept::new(callback);

    move || {
        if let Some(callback) = kept.take() {
            callback();
        }
    }
}

fn remove(key: u32) -> Option<Box<dyn Any>> {
    KEPT.with_borrow_mut(|kept| kept.remove(&key))
}
