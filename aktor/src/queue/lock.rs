#[cfg(all(
    feature = "wasm_threads",
    target_family = "wasm",
    target_feature = "atomics"
))]
pub use crate::threads::lock::{Mutex, MutexGuard};
#[cfg(not(all(
    feature = "wasm_threads",
    target_family = "wasm",
    target_feature = "atomics"
)))]
pub use parking_lot::{Mutex, MutexGuard};

#[cfg(all(
    feature = "wasm_threads",
    target_family = "wasm",
    target_feature = "atomics"
))]
pub fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.guard()
}

#[cfg(not(all(
    feature = "wasm_threads",
    target_family = "wasm",
    target_feature = "atomics"
)))]
pub fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock()
}
