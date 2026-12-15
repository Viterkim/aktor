mod impls;

use alloc::{boxed::Box, collections::BTreeMap, vec::Vec};
#[cfg(feature = "local")]
use core::cell::RefCell;
use core::{sync::atomic::AtomicBool, task::Waker};
use parking_lot::Mutex;
#[cfg(feature = "local")]
use {
    alloc::{rc::Rc, string::String},
    std::sync::Arc,
};

/// Shutdown signal for the running actor, returned by [`aktor_stopping`].
#[derive(Clone)]
pub struct AktorStopping(Stop);

#[derive(Clone)]
enum Stop {
    #[cfg(any(aktor_dedicated, feature = "bevy"))]
    Native(crate::owner_tasks::NativeStopping),
    #[cfg(feature = "local")]
    Local(Arc<LocalStop>),
}

/// Keep the guard while the blocking wait needs waking.
#[must_use]
pub struct AktorStopGuard {
    _registered: Guard,
}

enum Guard {
    #[cfg(any(aktor_dedicated, feature = "bevy"))]
    Native {
        _guard: Option<crate::owner_tasks::NativeStopGuard>,
    },
    #[cfg(feature = "local")]
    Local { _guard: Option<LocalStopGuard> },
}

#[cfg(any(not(target_family = "wasm"), feature = "bevy"))]
pub trait StopSend: Send {}
#[cfg(any(not(target_family = "wasm"), feature = "bevy"))]
impl<T: Send> StopSend for T {}

#[cfg(all(target_family = "wasm", not(feature = "bevy")))]
pub trait StopSend {}
#[cfg(all(target_family = "wasm", not(feature = "bevy")))]
impl<T> StopSend for T {}

#[cfg(any(not(target_family = "wasm"), feature = "bevy"))]
pub type Callback = Box<dyn FnOnce() + Send>;
#[cfg(all(target_family = "wasm", not(feature = "bevy")))]
pub type Callback = Box<dyn FnOnce()>;

#[derive(Default)]
pub struct StopFlag {
    stopping: AtomicBool,
    waits: Mutex<Waits>,
}

#[derive(Default)]
struct Waits {
    waiting: Vec<(usize, Waker)>,
    callbacks: BTreeMap<usize, Callback>,
    next: usize,
}

struct StopWait<'a> {
    flag: &'a StopFlag,
    id: Option<usize>,
}

#[cfg(feature = "local")]
#[derive(Default)]
pub struct LocalStop {
    pub flag: StopFlag,
    // Fast path flag so an owner poll with no caught panics skips the lock.
    pending: AtomicBool,
    caught: Mutex<Caught>,
}

#[cfg(feature = "local")]
#[derive(Default)]
struct Caught {
    panics: Vec<Box<dyn core::any::Any + Send>>,
    finished: bool,
    owner: Option<(String, crate::AktorExecution)>,
}

#[cfg(feature = "local")]
struct LocalStopGuard {
    stop: std::sync::Weak<LocalStop>,
    id: usize,
}

#[cfg(feature = "local")]
std::thread_local! {
    static LOCAL: RefCell<Option<Rc<crate::local::Jobs>>> = const { RefCell::new(None) };
}

#[cfg(all(aktor_browser, feature = "wasm_browser_worker_server"))]
tokio::task_local! {
    pub static WORKER: Arc<LocalStop>;
}

#[cfg(feature = "local")]
pub fn enter(jobs: Rc<crate::local::Jobs>) -> Option<Rc<crate::local::Jobs>> {
    LOCAL.replace(Some(jobs))
}

#[cfg(feature = "local")]
pub fn leave(previous: Option<Rc<crate::local::Jobs>>) {
    LOCAL.set(previous);
}

#[cfg(feature = "local")]
pub fn local_jobs() -> Option<Rc<crate::local::Jobs>> {
    LOCAL.with_borrow(Clone::clone)
}

/// How long a job of the current actor gets to finish once it stops.
#[cfg(all(feature = "remote", unix, aktor_dedicated))]
pub fn stop_budget() -> Option<core::time::Duration> {
    crate::owner_tasks::native_stopping().map(|stopping| stopping.budget())
}

/// Watch for the current actor shutting down. Call this from `start`, calls, `end`, or jobs while the actor is running.
#[track_caller]
pub fn aktor_stopping() -> AktorStopping {
    #[cfg(feature = "local")]
    if let Some(jobs) = local_jobs() {
        return AktorStopping(Stop::Local(jobs.stop.clone()));
    }

    #[cfg(all(aktor_browser, feature = "wasm_browser_worker_server"))]
    if let Ok(stop) = WORKER.try_get() {
        return AktorStopping(Stop::Local(stop));
    }

    #[cfg(any(aktor_dedicated, feature = "bevy"))]
    if let Some(native) = crate::owner_tasks::native_stopping() {
        return AktorStopping(Stop::Native(native));
    }

    panic!("aktor_stopping needs a running actor")
}
