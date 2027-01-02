pub(crate) mod failures;
pub(crate) mod shutdown;
pub(crate) mod signal;

#[cfg(aktor_dedicated)]
mod calls;
#[cfg(target_family = "wasm")]
mod clock;
#[cfg(aktor_dedicated)]
mod dropped;
mod impls;
mod joining;
#[cfg(not(target_family = "wasm"))]
mod native;
mod observer;
mod parent;
mod reach;
mod running;
#[cfg(aktor_tokio)]
mod shared;
#[cfg(aktor_dedicated)]
mod slow;
#[cfg(aktor_browser_threads)]
mod takeover;
#[cfg(aktor_dedicated)]
mod workers;
#[cfg(aktor_works)]
mod works;

#[cfg(aktor_dedicated)]
pub(crate) use calls::CallWait;
#[cfg(target_family = "wasm")]
pub use clock::Instant;
pub(crate) use impls::{AktorKillSwitch, shutdown_deadline};
pub(crate) use joining::StartCaller;
#[cfg(aktor_dedicated)]
pub(crate) use native::start_reaper;
pub(crate) use parent::WeakKill;
pub(crate) use signal as watch;
#[cfg(aktor_dedicated)]
pub use slow::aktor_on_slow_stop;
#[cfg(aktor_browser_threads)]
pub(crate) use takeover::OpeningThreadCrashed;

use crate::{
    AktorFailureInput, CloseRecord, FailureId, OwnerOutcome, StopCause,
    lock::{Mutex, SetOnce},
    start_context::{Member, Observer, StartPoll},
};
use core::{future::Future, pin::Pin};
use reach::{Controls, WeakControls};
use std::{collections::BTreeMap, sync::Arc, time::Duration};
#[cfg(not(target_family = "wasm"))]
use std::{
    sync::atomic::{AtomicBool, Ordering},
    time::Instant,
};

pub struct AktorGroup {
    stop_on_drop: bool,
    process: crate::AktorProcess,
    control: Controls,
    member: Member,
    actors: Arc<Owners>,
    #[cfg(aktor_dedicated)]
    backend: Option<crate::owner::ThreadBackend>,
}

struct Driver(AktorGroup);

#[cfg(aktor_dedicated)]
struct Closing {
    backend: crate::owner::ThreadBackend,
    driver: Driver,
}

pub struct Control {
    /// Set once an actor from `aktor_start` is up and belongs to its app or runner.
    joined: SetOnce<Controls>,
    stopping: SetOnce<Instant>,
    #[cfg(aktor_dedicated)]
    slow: SetOnce<Arc<Mutex<Vec<crate::AktorRinger>>>>,
    #[cfg(aktor_dedicated)]
    task_runtime: SetOnce<crate::AktorRuntime>,
    state: Mutex<State>,
    actors: std::sync::Weak<Owners>,
    signals: Arc<Signals>,
    late_calls: crate::report::LateCalls,
    failures: SetOnce<Arc<failures::FailureQueue>>,
    #[cfg(aktor_dedicated)]
    callers: calls::Callers,
    grace: crate::AktorLimit,
    #[cfg(aktor_browser_threads)]
    thread: u32,
    process: SetOnce<crate::AktorProcess>,
    #[cfg(not(target_family = "wasm"))]
    main_waits: AtomicBool,
}

pub struct Signals {
    stopping: watch::Signal<bool>,
    start_poll: watch::Signal<StartPoll>,
    completed: watch::Signal<Option<Arc<CloseRecord>>>,
    changed: watch::Signal<()>,
}

pub struct State {
    run_polls: Option<usize>,
    ended_early: Option<StopCause>,
    #[cfg(aktor_works)]
    works: BTreeMap<crate::ActorId, Arc<crate::work::Work>>,
    #[cfg(aktor_works)]
    work_registration_closed: bool,
    #[cfg(aktor_threads)]
    watching_tasks: bool,
    #[cfg(aktor_dedicated)]
    workers: workers::Workers,
    #[cfg(aktor_works)]
    refused_by: WeakControls,
    #[cfg(aktor_browser_threads)]
    idle: Vec<crate::threads::SharedWorker>,
    #[cfg(aktor_browser_threads)]
    hosts: Vec<Arc<crate::threads::Host>>,
    #[cfg(aktor_browser_threads)]
    retry_worker: [Option<Instant>; crate::work::Pool::MANAGED.len()],
    runners: Runners,
    joined: Vec<Arc<Signals>>,
    parent: Option<Parent>,
    closed_first: bool,
    runner_report: failures::RunnerReport,
    report: crate::Recorder,
    observer: Observer,
    final_report: Option<Arc<CloseRecord>>,
    #[cfg(not(target_family = "wasm"))]
    late_failure: bool,
    listening: bool,
    #[cfg(aktor_dedicated)]
    closing: Option<Closing>,
    deadline: Option<Instant>,
    #[cfg(not(target_family = "wasm"))]
    aborting: bool,
    finished: bool,
    callback_running: bool,
    shutdown_hook: Option<OnClose>,
    #[cfg(aktor_dedicated)]
    dropped: Option<dropped::Dropped>,
    #[cfg(aktor_dedicated)]
    callback_thread: Option<std::thread::ThreadId>,
    owner_report_lost: bool,
    closing_actor: Option<crate::ActorId>,
    ending: Option<crate::ActorId>,
    #[cfg(not(target_family = "wasm"))]
    running: Vec<crate::ActorId>,
}

struct Parent {
    group: WeakControls,
    registration: crate::ActorId,
    joins: bool,
}

type Runners = BTreeMap<crate::ActorId, AktorKillSwitch>;

#[cfg(not(target_family = "wasm"))]
pub(crate) struct ThreadLife {
    kill: AktorKillSwitch,
}

pub(crate) type CloseFuture<T = OwnerOutcome> = Pin<Box<dyn Future<Output = T> + Send>>;

#[cfg(not(target_family = "wasm"))]
type CallbackFuture = CloseFuture<()>;
#[cfg(target_family = "wasm")]
type CallbackFuture = crate::message::LocalFuture<'static, ()>;

type ShutdownObserver = Box<dyn FnOnce(CloseRecord) -> CallbackFuture + Send>;

enum OnClose {
    Callback(ShutdownObserver),
    ToApp,
}

pub(crate) trait Owned: Send + Sync {
    fn quitting(&self) {}
    fn close(&self);
    fn cut(&self) -> bool;

    fn jobs_gone(&self) -> Option<CloseFuture<()>> {
        None
    }

    fn leave_jobs(&self) {}

    fn missing_cut_report(&self) -> Option<AktorFailureInput> {
        None
    }

    fn jobs(&self, _: &str) -> Vec<crate::AktorRunning> {
        Vec::new()
    }
}

type Owners = Mutex<Vec<Arc<Entry>>>;

struct Entry {
    id: crate::ActorId,
    owned: Box<dyn Owned>,
    outcome: Mutex<Outcome>,
}

enum Outcome {
    Waiting(CloseFuture<Option<OwnerOutcome>>),
    Polling,
    Ended(Option<OwnerOutcome>),
}
