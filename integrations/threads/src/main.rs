#[cfg(all(target_family = "wasm", target_feature = "atomics"))]
mod audio;
#[cfg(all(target_family = "wasm", target_feature = "atomics"))]
mod browser;

use core::sync::atomic::{AtomicUsize, Ordering};

static STARTS: AtomicUsize = AtomicUsize::new(0);

fn main() {
    STARTS.fetch_add(1, Ordering::SeqCst);
}
