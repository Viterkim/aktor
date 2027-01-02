mod impls;

use crate::{few::Few, lock::Mutex, waker::StoredWaker};
#[cfg(feature = "local")]
use alloc::vec::Vec;
use alloc::{boxed::Box, collections::BTreeMap};
use core::sync::atomic::AtomicBool;
#[cfg(feature = "local")]
use core::{cell::RefCell, mem::ManuallyDrop};
#[cfg(feature = "local")]
use {
    alloc::{rc::Rc, string::String},
    std::sync::Arc,
};

/// Stop signal for an actor, thread or task. Use [`aktor_stopping`] in an actor.
/// Threads and tasks receive the signal as an argument. After a stop request,
/// `MustFinish` work can use the rest of the grace period to finish.
#[derive(Clone)]
pub struct AktorStopping(Stop);

#[derive(Clone)]
enum Stop {
    #[cfg(any(aktor_threads, feature = "bevy"))]
    Native(crate::owner_tasks::NativeStopping),
    #[cfg(feature = "local")]
    Local(Arc<LocalStop>),
    #[cfg(aktor_works)]
    Work(std::sync::Arc<crate::work::Work>),
}

/// Keeps the `on_stop` callback registered. Hold the guard until the blocking wait finishes.
#[must_use]
pub struct AktorStopGuard {
    _registered: Guard,
}

enum Guard {
    #[cfg(any(aktor_threads, feature = "bevy"))]
    Native {
        _guard: Option<crate::owner_tasks::NativeStopGuard>,
    },
    #[cfg(feature = "local")]
    Local { _guard: Option<LocalStopGuard> },
    #[cfg(aktor_works)]
    Work { _guard: Option<WorkStopGuard> },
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

#[cfg(aktor_works)]
pub type SendCallback = Box<dyn FnOnce() + Send>;

pub struct StopFlag<C = Callback> {
    stopping: AtomicBool,
    listeners: Mutex<Listeners<C>>,
}

struct Listeners<C> {
    wakers: Few<(usize, StoredWaker)>,
    callbacks: BTreeMap<usize, C>,
    next: usize,
}

struct StopWait<'a, C> {
    flag: &'a StopFlag<C>,
    id: Option<usize>,
}

#[cfg(aktor_works)]
struct WorkStopGuard {
    work: std::sync::Weak<crate::work::Work>,
    id: usize,
}

#[cfg(feature = "local")]
#[derive(Default)]
pub struct LocalStop {
    pub flag: StopFlag,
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
type Owner = Rc<crate::local::Shared>;

#[cfg(feature = "local")]
std::thread_local! {
    // Bevy drops local tasks on thread exit. Without ManuallyDrop, Rust could destroy LOCAL first.
    static LOCAL: RefCell<Option<ManuallyDrop<Owner>>> = const { RefCell::new(None) };
}

#[cfg(aktor_worker_server)]
tokio::task_local! {
    pub static WORKER: Arc<LocalStop>;
}

#[cfg(feature = "local")]
pub fn swap(owner: Option<Owner>) -> Option<Owner> {
    LOCAL
        .replace(owner.map(ManuallyDrop::new))
        .map(ManuallyDrop::into_inner)
}

#[cfg(all(feature = "local", aktor_works))]
pub struct LocalContextGuard(Option<Owner>);

#[cfg(all(feature = "local", aktor_works))]
pub fn suspend_actor() -> LocalContextGuard {
    LocalContextGuard(swap(None))
}

#[cfg(all(feature = "local", aktor_works))]
pub fn in_actor() -> bool {
    LOCAL.with_borrow(Option::is_some)
}

#[cfg(feature = "local")]
pub fn local_jobs() -> Option<Owner> {
    LOCAL.with_borrow(|owner| owner.as_deref().cloned())
}

#[cfg(all(aktor_remote, aktor_dedicated))]
pub fn stop_budget() -> Option<crate::AktorLimit> {
    crate::owner_tasks::native_stopping().map(|stopping| stopping.budget())
}

/// Get the actor's stop signal from `start`, a call, a job or `end`.
/// Panics outside an actor. In `aktor_thread` and `aktor_task` use the `stop` argument.
#[track_caller]
pub fn aktor_stopping() -> AktorStopping {
    #[cfg(aktor_works)]
    if crate::work::Work::current().is_some() {
        panic!("aktor_stopping requires an actor. Use the `stop` argument in a thread or task");
    }

    #[cfg(feature = "local")]
    if let Some(jobs) = local_jobs() {
        return AktorStopping(Stop::Local(jobs.stop.clone()));
    }

    #[cfg(aktor_worker_server)]
    if let Ok(stop) = WORKER.try_get() {
        return AktorStopping(Stop::Local(stop));
    }

    #[cfg(any(aktor_threads, feature = "bevy"))]
    if let Some(native) = crate::owner_tasks::native_stopping() {
        return AktorStopping(Stop::Native(native));
    }

    panic!("aktor_stopping needs a running actor")
}
