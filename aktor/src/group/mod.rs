use crate::start_context::Observer;
#[cfg(all(
    not(target_family = "wasm"),
    any(feature = "tokio", feature = "wasm_browser_workers")
))]
mod shared;
pub(crate) mod shutdown;

#[cfg(aktor_dedicated)]
mod calls;
#[cfg(target_family = "wasm")]
mod clock;
mod impls;
#[cfg(not(target_family = "wasm"))]
mod native;
mod observer;
mod polling;
#[cfg(aktor_browser_threads)]
pub(crate) mod signal;

use crate::AktorFailureInput;
use crate::AktorShutdownReport;
#[cfg(aktor_dedicated)]
pub(crate) use calls::CallWait;
#[cfg(target_family = "wasm")]
pub use clock::Instant;
pub(crate) use impls::{AktorKillSwitch, shutdown_deadline};

use crate::lock::Mutex;
use crate::{FailureId, OwnerOutcome, StopCause};
use core::{future::Future, pin::Pin};
#[cfg(aktor_browser_threads)]
pub(crate) use signal as watch;
#[cfg(not(target_family = "wasm"))]
use std::time::Instant;
#[cfg(target_family = "wasm")]
use std::{cell::RefCell, rc::Rc};
use std::{
    collections::btree_map,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
#[cfg(not(aktor_browser_threads))]
pub(crate) use tokio::sync::watch;

pub struct AktorGroup {
    stop_on_drop: bool,
    #[cfg(not(target_family = "wasm"))]
    process: crate::AktorProcess,
    control: Arc<Control>,
    startup_failure: crate::start_context::Registration<Arc<std::sync::OnceLock<FailureId>>>,
    actors: Owners,
    #[cfg(aktor_dedicated)]
    supervisor: Option<crate::executor::Spawner>,
    #[cfg(target_family = "wasm")]
    shutdown_hook: Rc<RefCell<Option<ShutdownObserver>>>,
}

#[cfg(target_family = "wasm")]
use std::rc::Rc as DriverRef;
#[cfg(not(target_family = "wasm"))]
use std::sync::Arc as DriverRef;

struct Driver(AktorGroup);

struct Control {
    stopping: std::sync::OnceLock<Instant>,
    state: Mutex<State>,
    changed: watch::Sender<Option<Instant>>,
    completed: watch::Sender<Option<Arc<AktorShutdownReport>>>,
    late_calls: crate::report::LateCalls,
    #[cfg(aktor_dedicated)]
    callers: calls::Callers,
    grace: Duration,
    #[cfg(not(target_family = "wasm"))]
    process: std::sync::OnceLock<crate::AktorProcess>,
    application_changed: watch::Sender<()>,
}

struct State {
    ended_early: Option<StopCause>,
    #[cfg(any(aktor_dedicated, aktor_browser_local))]
    waiting_work: Vec<tokio::sync::oneshot::Sender<()>>,
    runners: Runners,
    parent: Option<Parent>,
    report: crate::Recorder,
    observer: Observer,
    final_report: Option<Arc<AktorShutdownReport>>,
    #[cfg(not(target_family = "wasm"))]
    late_failure: bool,
    listening: bool,
    deadline: Option<Instant>,
    #[cfg(not(target_family = "wasm"))]
    hard_deadline: Option<Instant>,
    #[cfg(not(target_family = "wasm"))]
    aborting: bool,
    finished: bool,
    #[cfg(not(target_family = "wasm"))]
    callback_running: bool,
    #[cfg(not(target_family = "wasm"))]
    shutdown_hook: Option<ShutdownObserver>,
    owner_report_lost: bool,
    owner_deadlines: std::collections::BTreeMap<crate::ActorId, Option<Instant>>,
    polling: btree_map::BTreeMap<crate::ActorId, Arc<AtomicBool>>,
    registered: usize,
    #[cfg(not(target_family = "wasm"))]
    running: Vec<(crate::ActorId, crate::AktorStuck)>,
}

struct Parent {
    group: std::sync::Weak<Control>,
    registration: crate::ActorId,
}

#[derive(Default)]
struct Runners(btree_map::BTreeMap<crate::ActorId, AktorKillSwitch>);
impl IntoIterator for Runners {
    type Item = AktorKillSwitch;
    type IntoIter = btree_map::IntoValues<crate::ActorId, AktorKillSwitch>;

    fn into_iter(self) -> Self::IntoIter {
        self.0.into_values()
    }
}
impl<'a> IntoIterator for &'a Runners {
    type Item = &'a AktorKillSwitch;
    type IntoIter = btree_map::Values<'a, crate::ActorId, AktorKillSwitch>;

    fn into_iter(self) -> Self::IntoIter {
        self.0.values()
    }
}

#[cfg(not(target_family = "wasm"))]
pub(crate) struct ThreadLife {
    kill: AktorKillSwitch,
    armed: bool,
}

#[cfg(not(target_family = "wasm"))]
type CloseFuture<T = OwnerOutcome> = Pin<Box<dyn Future<Output = T> + Send>>;
#[cfg(target_family = "wasm")]
type CloseFuture<T = OwnerOutcome> = Pin<Box<dyn Future<Output = T>>>;

#[cfg(not(target_family = "wasm"))]
type Action = Box<dyn FnOnce() + Send>;
#[cfg(target_family = "wasm")]
type Action = Box<dyn FnOnce()>;

#[cfg(not(target_family = "wasm"))]
type Cancel = Box<dyn FnMut(bool) + Send>;
#[cfg(target_family = "wasm")]
type Cancel = Box<dyn FnMut(bool)>;

#[cfg(not(target_family = "wasm"))]
type GiveUp = Box<dyn FnOnce() -> bool + Send>;
#[cfg(target_family = "wasm")]
type GiveUp = Box<dyn FnOnce() -> bool>;

#[cfg(not(target_family = "wasm"))]
type ShutdownObserver = Box<dyn FnOnce(AktorShutdownReport) -> CloseFuture<()> + Send>;
#[cfg(target_family = "wasm")]
type ShutdownObserver = Box<dyn FnOnce(AktorShutdownReport) -> CloseFuture<()>>;

#[cfg(not(target_family = "wasm"))]
type Owners = Arc<Mutex<Vec<Entry>>>;
#[cfg(target_family = "wasm")]
type Owners = Rc<RefCell<Vec<Entry>>>;

struct Entry {
    stuck: crate::AktorStuck,
    id: crate::ActorId,
    #[cfg(aktor_browser_threads)]
    release_parent: Option<Box<dyn FnOnce() -> Vec<String>>>,
    start: Option<Action>,
    cancel: Cancel,
    give_up: Option<GiveUp>,
    outcome: futures_util::future::Shared<CloseFuture<Option<OwnerOutcome>>>,
}
