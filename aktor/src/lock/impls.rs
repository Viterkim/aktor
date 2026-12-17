use super::*;
use core::hint::spin_loop;

impl<T> Mutex<T> {
    pub const fn new(value: T) -> Self {
        Self(parking_lot::Mutex::new(value))
    }

    pub fn lock<R>(&self, run: impl FnOnce(&T) -> R) -> R {
        run(&self.guard())
    }

    pub fn try_guard(&self) -> Option<MutexGuard<'_, T>> {
        self.0.try_lock()
    }

    pub fn guard(&self) -> MutexGuard<'_, T> {
        loop {
            // We can't use lock() here because the browser forbids atomic waits on the main thread.
            if let Some(guard) = self.try_guard() {
                return guard;
            }
            spin_loop();
        }
    }
}
