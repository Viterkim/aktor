mod impls;

pub use impls::aktor_after;

use crate::lock::Mutex;
use alloc::collections::BTreeMap;
use core::panic::Location;
use std::time::Instant;

/// What [`aktor_after`] waits for. Gone when you drop it.
#[must_use = "it's gone when you drop it, and `let _ =` drops it right here. Keep it in a field or a `_name`"]
pub struct AktorAfter {
    at: At,
}

/// The number is there because two of them can have the same time.
type At = (Instant, u64);

struct Later {
    run: Box<dyn FnOnce() + Send>,
    caller: &'static Location<'static>,
}

struct Clock {
    waiting: BTreeMap<At, Later>,
    next: u64,
    watched: bool,
}

static CLOCK: Mutex<Clock> = Mutex::new(Clock {
    waiting: BTreeMap::new(),
    next: 0,
    watched: false,
});
static CHANGED: parking_lot::Condvar = parking_lot::Condvar::new();
