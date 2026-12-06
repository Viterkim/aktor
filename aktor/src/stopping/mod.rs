mod impls;

use alloc::{boxed::Box, collections::BTreeMap, vec::Vec};
#[cfg(feature = "local")]
use core::cell::RefCell;
use core::{sync::atomic::AtomicBool, task::Waker};
use std::sync::Mutex;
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

// Each side unregisters its callback when dropped. `None` when the callback already ran.
enum Guard {
    #[cfg(any(aktor_dedicated, feature = "bevy"))]
    Native {
        _guard: Option<crate::owner_tasks::NativeStopGuard>,
    },
    #[cfg(feature = "local")]
    Local { _guard: Option<LocalStopGuard> },
}

/// `Send` where a native owner may run the callback on another thread. A page owner runs it on
/// its own thread, so it can hold an `Rc`.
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

/// An owner's stop: what `is_stopping()` reads, what `stopped()` waits on and where `on_stop`
/// callbacks wait. Native admission and local mailboxes close the same one, so the two can't
/// drift apart. Panics are the owner's business, each side contains its callbacks its own way.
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

/// `stopped()` on an owner. Dropping it takes its waker back out.
struct StopWait<'a> {
    flag: &'a StopFlag,
    id: Option<usize>,
}

/// A local owner's stop. A callback that ran or got dropped off its close may panic on another
/// task, the panic waits in here until the owner's next poll, close or finish reports it.
#[cfg(feature = "local")]
#[derive(Default)]
pub struct LocalStop {
    pub flag: StopFlag,
    /// Set while `caught` holds panics, so an owner poll with nothing caught takes no lock.
    pending: AtomicBool,
    caught: Mutex<Caught>,
}

#[cfg(feature = "local")]
#[derive(Default)]
struct Caught {
    panics: Vec<Box<dyn core::any::Any + Send>>,
    /// The owner published its result, nothing takes `panics` anymore.
    finished: bool,
    /// Who the owner is, for a panic after it finished.
    owner: Option<(String, crate::AktorExecution)>,
}

#[cfg(feature = "local")]
struct LocalStopGuard {
    stop: std::sync::Weak<LocalStop>,
    id: usize,
}

#[cfg(feature = "local")]
std::thread_local! {
    /// The local owner being polled right now.
    static LOCAL: RefCell<Option<Rc<crate::local::Jobs>>> = const { RefCell::new(None) };
}

/// Poll as the owner of `stop`, so `aktor_stopping()` answers with it. Hand what this returns
/// back to [`leave`] once the poll is done.
#[cfg(feature = "local")]
pub fn enter(jobs: Rc<crate::local::Jobs>) -> Option<Rc<crate::local::Jobs>> {
    LOCAL.replace(Some(jobs))
}

/// Puts the previous owner back.
#[cfg(feature = "local")]
pub fn leave(previous: Option<Rc<crate::local::Jobs>>) {
    LOCAL.set(previous);
}

#[cfg(feature = "local")]
pub fn local_jobs() -> Option<Rc<crate::local::Jobs>> {
    LOCAL.with_borrow(Clone::clone)
}

/// Handle for observing when the running actor starts shutting down. Works in a native owner's
/// `start`, calls, `end` and jobs, and in a local owner's (page included) while it polls them.
#[track_caller]
pub fn aktor_stopping() -> AktorStopping {
    #[cfg(feature = "local")]
    if let Some(jobs) = local_jobs() {
        return AktorStopping(Stop::Local(jobs.stop.clone()));
    }

    #[cfg(any(aktor_dedicated, feature = "bevy"))]
    if let Some(native) = crate::owner_tasks::native_stopping() {
        return AktorStopping(Stop::Native(native));
    }

    panic!("aktor_stopping needs a running actor")
}
