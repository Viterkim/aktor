use core::hint::spin_loop;
pub use parking_lot::MutexGuard;

pub struct Mutex<T>(parking_lot::Mutex<T>);
impl<T> Mutex<T> {
    pub const fn new(value: T) -> Self {
        Self(parking_lot::Mutex::new(value))
    }

    pub fn lock<R>(&self, run: impl FnOnce(&T) -> R) -> R {
        run(&self.guard())
    }

    pub fn guard(&self) -> MutexGuard<'_, T> {
        guard(&self.0)
    }
}

pub fn guard<T>(mutex: &parking_lot::Mutex<T>) -> MutexGuard<'_, T> {
    loop {
        // Browser main cannot wait synchronously on an atomic lock, and lock() would.
        if let Some(guard) = mutex.try_lock() {
            return guard;
        }
        spin_loop();
    }
}
