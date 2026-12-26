#[cfg(aktor_atomic_slots)]
mod exchange;
mod impls;
#[cfg(aktor_native_slots)]
pub(crate) mod native;

/// The clock of the platform, for `wait_until` and `next_until`.
#[cfg(aktor_browser)]
pub use crate::group::Instant as AktorInstant;
#[cfg(all(feature = "embassy", not(any(aktor_browser, aktor_native_slots))))]
pub use embassy_time::Instant as AktorInstant;
#[cfg(aktor_native_slots)]
pub use std::time::Instant as AktorInstant;

#[cfg(aktor_works)]
use crate::{lock::Mutex, work::Work};
#[cfg(aktor_browser)]
pub(crate) use impls::browser::yield_now;
pub use impls::{aktor_audio_settings, aktor_slot, aktor_slot_with};

#[cfg(not(aktor_atomic_slots))]
use crate::lock::Lock;
#[cfg(aktor_browser_threads)]
use crate::threads::Sleeper;
#[cfg(not(aktor_browser_threads))]
use crate::waker::Waiter;
#[cfg(target_has_atomic = "ptr")]
use alloc::sync::Arc;
#[cfg(aktor_atomic_slots)]
use exchange::Exchange;
use portable_atomic::AtomicBool;
#[cfg(any(aktor_browser, not(aktor_browser_threads)))]
use portable_atomic::AtomicU8;
#[cfg(aktor_works)]
use portable_atomic::{AtomicU64, AtomicUsize};
#[cfg(not(target_has_atomic = "ptr"))]
use portable_atomic_util::Arc;
#[cfg(aktor_works)]
use std::sync::Weak;

pub struct AktorSlotWriter<T> {
    shared: Arc<Shared<T>>,
    bell: Option<AktorRinger>,
}

pub struct AktorSlotReader<T> {
    shared: Arc<Shared<T>>,
}

pub struct AktorAudioSettings<T> {
    newest: AktorSlotReader<T>,
    current: Option<T>,
}

#[derive(Default)]
pub struct AktorBell {
    shared: Arc<Bell>,
}

#[derive(Clone)]
pub struct AktorRinger {
    shared: Arc<Bell>,
}

/// How a wait on a slot ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use]
pub enum AktorWait<T> {
    Ready(T),
    TimedOut,
    /// Your thread or task is stopped, so save what you have and return. With `MustFinish` you get what's in the slot
    /// before this, with `CanBeCut` it stays in there. Every wait after this says it right away, so a loop that goes on
    /// spins. Async code with `CanBeCut` gets dropped at its next wait.
    Stopped,
    /// You took the last value and nobody can send another one.
    WriterGone,
}

/// How a wait with a time on a bell ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use]
pub enum AktorRang {
    Yes,
    TimedOut,
    /// Your thread or task is stopped, so save what you have and return. Every wait after this says it right away, so a
    /// loop that goes on spins. Async code with `CanBeCut` gets dropped at its next wait.
    Stopped,
}

#[cfg(any(aktor_browser, aktor_native_slots, feature = "embassy"))]
#[derive(Clone, Copy)]
enum Until {
    Forever,
    About(AktorInstant),
    Exactly(AktorInstant),
}

struct Entry<T> {
    value: Option<T>,
    unread: bool,
}

struct Shared<T> {
    #[cfg(not(aktor_atomic_slots))]
    value: Lock<Entry<T>>,
    #[cfg(aktor_atomic_slots)]
    value: Exchange<T>,
    reader_gone: AtomicBool,
    writer_gone: AtomicBool,
    signal: Arc<Bell>,
}

#[derive(Default)]
pub struct Bell {
    rang: AtomicBool,
    #[cfg(aktor_works)]
    stops_with: AtomicU64,
    /// Odd while `change` has the value in its hands. The slot is empty then, but the value isn't gone.
    #[cfg(aktor_works)]
    changes: AtomicUsize,
    #[cfg(not(aktor_browser_threads))]
    waiter: Waiter,
    #[cfg(not(aktor_browser_threads))]
    armed: AtomicU8,
    #[cfg(aktor_native_slots)]
    sleeping: native::Sleeper,
    #[cfg(aktor_browser_threads)]
    sleeping: Sleeper,
    #[cfg(aktor_browser)]
    pending: AtomicBool,
    #[cfg(aktor_browser)]
    reads: AtomicU8,
}

#[cfg(not(aktor_browser_threads))]
const NOBODY: u8 = 0;
#[cfg(not(aktor_browser_threads))]
const TASK: u8 = 1;
#[cfg(aktor_native_slots)]
const THREAD: u8 = 2;

#[cfg(aktor_works)]
struct Changing<'a>(&'a Bell);

#[cfg(not(aktor_browser_threads))]
struct Waiting<'a>(&'a Bell);

#[cfg(aktor_works)]
pub struct WaitedOn {
    /// Never 0, in `stops_with` that's a bell that no work rings.
    id: u64,
    bells: Mutex<Known>,
}

#[cfg(aktor_works)]
struct Known {
    bells: Vec<Weak<Bell>>,
    prune_at: usize,
}
