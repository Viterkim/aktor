#[cfg(aktor_browser_threads)]
mod impls;

#[cfg(all(not(feature = "std"), aktor_cross_core))]
pub(crate) use crate::cross_core::Lock;
#[cfg(all(feature = "std", not(aktor_browser_threads)))]
pub use parking_lot::Mutex;
#[cfg(feature = "std")]
pub use parking_lot::MutexGuard;

#[cfg(not(feature = "std"))]
use core::cell::RefCell;

#[cfg(aktor_browser_threads)]
#[derive(Default)]
pub struct Mutex<T>(parking_lot::Mutex<T>);

#[cfg(feature = "std")]
pub type Lock<T> = Mutex<T>;
#[cfg(all(not(feature = "std"), not(aktor_cross_core)))]
pub type Lock<T> = critical_section::Mutex<RefCell<T>>;

#[cfg(feature = "std")]
pub fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    #[cfg(aktor_browser_threads)]
    {
        mutex.guard()
    }

    #[cfg(not(aktor_browser_threads))]
    {
        mutex.lock()
    }
}

pub fn new<T>(value: T) -> Lock<T> {
    #[cfg(not(feature = "std"))]
    let value = RefCell::new(value);

    Lock::new(value)
}

pub fn with<T, R>(mutex: &Lock<T>, run: impl FnOnce(&mut T) -> R) -> R {
    #[cfg(feature = "std")]
    {
        run(&mut lock(mutex))
    }

    #[cfg(all(not(feature = "std"), aktor_cross_core))]
    {
        mutex.lock(|value| run(value.get_mut()))
    }

    #[cfg(all(not(feature = "std"), not(aktor_cross_core)))]
    {
        critical_section::with(|section| run(&mut mutex.borrow_ref_mut(section)))
    }
}
