#[cfg(aktor_shared_group)]
mod impls;

#[cfg(all(not(feature = "std"), aktor_cross_core))]
pub(crate) use embassy_sync::blocking_mutex::CriticalSectionMutex as Lock;
#[cfg(all(feature = "std", not(aktor_browser_threads)))]
pub use parking_lot::Mutex;
#[cfg(feature = "std")]
pub use parking_lot::MutexGuard;

#[cfg(aktor_browser_threads)]
use crate::group::Instant;
#[cfg(all(not(feature = "std"), not(aktor_cross_core)))]
use core::cell::RefCell;
#[cfg(aktor_browser_threads)]
use core::{sync::atomic::AtomicBool, time::Duration};

#[cfg(aktor_browser_threads)]
#[derive(Debug, Default)]
pub struct Mutex<T> {
    inner: parking_lot::Mutex<T>,
    lost: AtomicBool,
}

/// Our locks are only held for a few lines, so a lock that stays busy after a crash went down with that thread.
#[cfg(aktor_browser_threads)]
struct Patience {
    looked: Instant,
    waited: Duration,
    warned: bool,
}

/// Two threads that fill a plain `OnceLock` at once wait for each other with `Atomics.wait`, and that kills the page.
#[cfg(aktor_shared_group)]
pub struct SetOnce<T> {
    writing: Mutex<()>,
    value: std::sync::OnceLock<T>,
}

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
    #[cfg(all(not(feature = "std"), not(aktor_cross_core)))]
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
        mutex.lock(run)
    }

    #[cfg(all(not(feature = "std"), not(aktor_cross_core)))]
    {
        critical_section::with(|section| run(&mut mutex.borrow_ref_mut(section)))
    }
}
