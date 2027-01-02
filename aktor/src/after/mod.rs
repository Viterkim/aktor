mod impls;

pub use impls::aktor_after;

use crate::lock::Mutex;
use alloc::collections::BTreeMap;
use core::panic::Location;
use std::time::Instant;

/// Drop to cancel a pending [`aktor_after`].
#[must_use = "`let _ =` cancels the pending timer immediately. Keep the guard in a field or bind it to `_name`"]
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
