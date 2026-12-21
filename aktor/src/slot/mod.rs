#[cfg(aktor_atomic_slots)]
mod exchange;
mod impls;
#[cfg(aktor_native_slots)]
mod native;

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
#[cfg(aktor_browser)]
use portable_atomic::AtomicU8;
#[cfg(not(target_has_atomic = "ptr"))]
use portable_atomic_util::Arc;

pub struct AktorSlot<T> {
    shared: Arc<Shared<T>>,
    bell: Option<AktorRinger>,
}

pub struct AktorNewest<T> {
    shared: Arc<Shared<T>>,
}

pub struct AktorAudioSettings<T> {
    newest: AktorNewest<T>,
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
pub enum AktorWait<T = ()> {
    Ready(T),
    TimedOut,
    Stopped,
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
    signal: Signal,
}

#[derive(Default)]
struct Bell {
    rang: AtomicBool,
    signal: Signal,
}

#[derive(Default)]
struct Signal {
    #[cfg(not(aktor_browser_threads))]
    waiter: Waiter,
    #[cfg(not(aktor_browser_threads))]
    task_armed: AtomicBool,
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
struct Waiting<'a>(&'a Signal);
