#[cfg(all(target_family = "wasm", target_feature = "atomics"))]
mod audio;
#[cfg(all(target_family = "wasm", target_feature = "atomics"))]
mod browser;
#[cfg(all(target_family = "wasm", target_feature = "atomics"))]
mod quit;
#[cfg(all(target_family = "wasm", target_feature = "atomics"))]
mod runners;
#[cfg(all(target_family = "wasm", target_feature = "atomics"))]
#[path = "../../squares/host.rs"]
mod squares;
#[cfg(all(target_family = "wasm", target_feature = "atomics"))]
mod tasks;

use core::sync::atomic::{AtomicUsize, Ordering};

static STARTS: AtomicUsize = AtomicUsize::new(0);

fn main() {
    STARTS.fetch_add(1, Ordering::SeqCst);
}
