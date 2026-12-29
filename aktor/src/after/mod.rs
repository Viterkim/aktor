mod impls;

pub use impls::aktor_after;

use crate::lock::Mutex;
use alloc::collections::BTreeMap;
use core::panic::Location;
use std::time::Instant;

/// Drop to cancel a pending [`aktor_after`].
#[must_use = "it's gone when you drop it, and `let _ =` drops it right here. Keep it in a field or a `_name`"]
pub struct AktorAfter {
    at: TimerKey,
}

type TimerKey = (Instant, u64);

struct Timer {
    run: Box<dyn FnOnce() + Send>,
    caller: &'static Location<'static>,
}

struct Clock {
    waiting: BTreeMap<TimerKey, Timer>,
    next: u64,
    thread_running: bool,
}

static CLOCK: Mutex<Clock> = Mutex::new(Clock {
    waiting: BTreeMap::new(),
    next: 0,
    thread_running: false,
});
static CHANGED: parking_lot::Condvar = parking_lot::Condvar::new();
