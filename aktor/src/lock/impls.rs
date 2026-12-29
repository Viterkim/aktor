use super::*;
#[cfg(aktor_browser_threads)]
use crate::{js::refuse, report::print_late, threads::any_crashed};
#[cfg(aktor_browser_threads)]
use core::{hint::spin_loop, sync::atomic::Ordering};
use std::sync::OnceLock;

impl<T> SetOnce<T> {
    pub fn get(&self) -> Option<&T> {
        self.value.get()
    }

    pub fn get_or_init(&self, value: impl FnOnce() -> T) -> &T {
        if let Some(value) = self.get() {
            return value;
        }

        let _writing = lock(&self.writing);
        self.value.get_or_init(value)
    }

    #[cfg(any(aktor_threads, feature = "bevy"))]
    pub fn set(&self, value: T) -> Result<(), T> {
        let _writing = lock(&self.writing);
        self.value.set(value)
    }
}
impl<T> Default for SetOnce<T> {
    fn default() -> Self {
        Self {
            writing: new(()),
            value: OnceLock::new(),
        }
    }
}
impl<T> From<T> for SetOnce<T> {
    fn from(value: T) -> Self {
        Self {
            writing: new(()),
            value: OnceLock::from(value),
        }
    }
}

#[cfg(aktor_browser_threads)]
impl<T> Mutex<T> {
    pub const fn new(value: T) -> Self {
        Self {
            inner: parking_lot::Mutex::new(value),
            lost: AtomicBool::new(false),
        }
    }

    pub fn get_mut(&mut self) -> &mut T {
        self.inner.get_mut()
    }

    pub fn try_guard(&self) -> Option<MutexGuard<'_, T>> {
        self.inner.try_lock()
    }

    pub fn guard(&self) -> MutexGuard<'_, T> {
        self.try_guard().unwrap_or_else(|| self.spin())
    }

    // Never use `lock()` here, the browser forbids atomic waits on the main thread.
    #[cold]
    fn spin(&self) -> MutexGuard<'_, T> {
        let mut wait = LockWait::new();

        loop {
            for _ in 0..1000 {
                if let Some(guard) = self.try_guard() {
                    return guard;
                }
                spin_loop();
            }

            if self.lost.load(Ordering::Relaxed) || wait.timed_out() {
                self.lost.store(true, Ordering::Relaxed);
                refuse(
                    "A browser thread crashed while it had one of aktor's locks, and nobody gets that one back. The page has to be reloaded.",
                );
            }
        }
    }
}

#[cfg(aktor_browser_threads)]
impl LockWait {
    fn new() -> Self {
        Self {
            last_check: Instant::now(),
            elapsed: Duration::ZERO,
            warned: false,
        }
    }

    fn timed_out(&mut self) -> bool {
        // The thread holding the lock can't release it while the laptop sleeps.
        let now = Instant::now();
        let gap = now.saturating_duration_since(self.last_check);
        self.last_check = now;
        self.elapsed += gap.min(Duration::from_millis(20));

        if any_crashed() {
            return self.elapsed >= Duration::from_secs(2);
        }
        if !self.warned && self.elapsed >= Duration::from_secs(5) {
            self.warned = true;
            print_late(
                "Aktor: this thread waits for one of aktor's locks for 5 seconds now",
                "No thread of aktor's crashed. A thread you opened yourself can have it, or one that's paused in the debugger.",
            );
        }
        false
    }
}
