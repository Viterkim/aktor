#[cfg(aktor_atomic_slots)]
mod exchange;
mod impls;
#[cfg(aktor_native_slots)]
pub(crate) mod native;

/// The platform clock for `wait_until` and `next_until`.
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
pub use impls::{aktor_audio_settings, aktor_latest, aktor_latest_with};
#[cfg(all(
    feature = "std",
    any(not(target_family = "wasm"), aktor_browser_threads)
))]
pub use impls::{aktor_sleep, aktor_sleep_until};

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

pub struct AktorLatestWriter<T> {
    shared: Arc<Shared<T>>,
    bell: Option<AktorRinger>,
}

pub struct AktorLatestReader<T> {
    shared: Arc<Shared<T>>,
}

pub struct AktorAudioSettings<T> {
    newest: AktorLatestReader<T>,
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use]
pub enum AktorWait<T> {
    Ready(T),
    TimedOut,
    /// With `MustFinish` you can read the last value before `Stopped`.
    /// With `CanBeCut` the value stays unread.
    ///
    /// Don't loop on `Stopped`. Blocking waits return immediately and aktor drops
    /// a `CanBeCut` task when it yields.
    Stopped,
    /// The writer was dropped and there's nothing left to read.
    WriterGone,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use]
pub enum AktorRang {
    Yes,
    TimedOut,
    /// Don't loop on `Stopped`. Blocking waits return immediately and aktor drops
    /// a `CanBeCut` task when it yields.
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
    // Odd during `change`. The reader mustn't return Stopped while the writer updates the value.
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
const DISARMED: u8 = 0;
#[cfg(not(aktor_browser_threads))]
const TASK: u8 = 1;
#[cfg(aktor_native_slots)]
const THREAD: u8 = 2;

#[cfg(aktor_works)]
struct Changing<'a>(&'a Bell);

#[cfg(not(aktor_browser_threads))]
struct Waiting<'a>(&'a Bell);

#[cfg(aktor_works)]
pub struct StopBells {
    id: u64,
    registered: Mutex<Registrations>,
}

#[cfg(aktor_works)]
struct Registrations {
    bells: Vec<Weak<Bell>>,
    prune_at: usize,
}
