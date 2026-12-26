#[cfg(aktor_tokio)]
mod shared;
pub(crate) mod shutdown;

#[cfg(aktor_dedicated)]
mod calls;
#[cfg(target_family = "wasm")]
mod clock;
#[cfg(aktor_dedicated)]
mod dropped;
mod impls;
#[cfg(not(target_family = "wasm"))]
mod native;
mod observer;
mod parent;
mod polling;
mod reach;
pub(crate) mod signal;
#[cfg(aktor_browser_threads)]
mod takeover;
pub(crate) mod telling;
#[cfg_attr(not(any(aktor_dedicated, aktor_browser_local)), allow(dead_code))]
pub(crate) mod turns;
#[cfg(aktor_works)]
mod works;

use reach::{Controls, WeakControls};

use crate::{
    AktorFailureInput, CloseRecord, FailureId, OwnerOutcome, StopCause,
    start_context::{Member, Observer, StartPoll},
};
#[cfg(aktor_dedicated)]
pub(crate) use calls::CallWait;
#[cfg(target_family = "wasm")]
pub use clock::Instant;
pub(crate) use impls::{AktorKillSwitch, shutdown_deadline};
#[cfg(all(aktor_works, not(target_family = "wasm")))]
pub(crate) use native::poke;
#[cfg(aktor_dedicated)]
pub(crate) use native::start_reaper;
pub(crate) use parent::WeakKill;
#[cfg(aktor_task)]
pub(crate) use polling::Polls;
#[cfg(aktor_browser_threads)]
pub(crate) use takeover::{Driven, OpeningThreadCrashed};

use crate::lock::{Mutex, SetOnce};
use core::{future::Future, pin::Pin};
pub(crate) use signal as watch;
#[cfg(not(target_family = "wasm"))]
use std::time::Instant;
use std::{
    collections::btree_map,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

pub struct AktorGroup {
    stop_on_drop: bool,
    process: crate::AktorProcess,
    control: Controls,
    member: Member,
    actors: Owners,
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
    stopping: SetOnce<Instant>,
    state: Mutex<State>,
    signals: Arc<Signals>,
    start_never_returns: AtomicBool,
    late_calls: crate::report::LateCalls,
    teller: SetOnce<telling::Teller>,
    closed_runner: telling::ClosedRunner,
    #[cfg(aktor_dedicated)]
    callers: calls::Callers,
    grace: Duration,
    process: SetOnce<crate::AktorProcess>,
    #[cfg(not(target_family = "wasm"))]
    main_waits: AtomicBool,
}

pub struct Signals {
    stopping: watch::Signal<Option<Instant>>,
    start_poll: watch::Signal<StartPoll>,
    completed: watch::Signal<Option<Arc<CloseRecord>>>,
    changed: watch::Signal<()>,
}

pub struct State {
    ended_early: Option<StopCause>,
    #[cfg(aktor_works)]
    works: btree_map::BTreeMap<crate::ActorId, Arc<crate::work::Work>>,
    #[cfg(aktor_works)]
    works_over: bool,
    #[cfg(aktor_works)]
    refused_by: WeakControls,
    #[cfg(aktor_browser_threads)]
    idle: Vec<crate::threads::SharedSeat>,
    #[cfg(aktor_browser_threads)]
    hosts: Vec<Arc<crate::threads::Host>>,
    runners: Runners,
    after_runners: Option<Duration>,
    parent: Option<Parent>,
    closed_first: bool,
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
    #[cfg(not(target_family = "wasm"))]
    callback_running: bool,
    shutdown_hook: Option<OnClose>,
    #[cfg(aktor_dedicated)]
    dropped: Option<dropped::Dropped>,
    #[cfg(aktor_dedicated)]
    told_on: Option<std::thread::ThreadId>,
    owner_report_lost: bool,
    owner_turns: ByActor<EndTurn>,
    waited: bool,
    polling: ByActor<Arc<turns::Turns>>,
    #[cfg(not(target_family = "wasm"))]
    running: Vec<(crate::ActorId, crate::AktorStuck)>,
}

#[derive(Clone, Copy)]
enum EndTurn {
    Open {
        patience: Option<Instant>,
        call_cut: bool,
    },
    Taken(EndTime),
    Closed,
}

#[derive(Clone, Copy)]
pub struct EndTime {
    began: Instant,
    until: Instant,
    lost: Duration,
}

struct ByActor<T>(Vec<(crate::ActorId, T)>);

struct Parent {
    group: WeakControls,
    registration: crate::ActorId,
}

type Runners = btree_map::BTreeMap<crate::ActorId, AktorKillSwitch>;

#[cfg(not(target_family = "wasm"))]
pub(crate) struct ThreadLife {
    kill: AktorKillSwitch,
    armed: bool,
}

pub(crate) type CloseFuture<T = OwnerOutcome> = Pin<Box<dyn Future<Output = T> + Send>>;

#[cfg(not(target_family = "wasm"))]
type Telling = CloseFuture<()>;
#[cfg(target_family = "wasm")]
type Telling = crate::message::LocalFuture<'static, ()>;

type ShutdownObserver = Box<dyn FnOnce(CloseRecord) -> Telling + Send>;

enum OnClose {
    Tells(ShutdownObserver),
    ToApp,
}

pub(crate) trait Owned: Send + Sync {
    fn close(&self);
    fn cut(&self, cut: crate::Cut);

    fn give_up(&self) -> bool {
        false
    }

    fn left_behind(&self) {}
}

/// An actor stays in here until it's gone, so the page can finish the close when the thread that does it traps.
type Owners = Arc<Mutex<Vec<Arc<Entry>>>>;

struct Entry {
    stuck: crate::AktorStuck,
    id: crate::ActorId,
    asked: Mutex<Option<Instant>>,
    patience: Mutex<Option<Instant>>,
    owned: Box<dyn Owned>,
    closed: AtomicBool,
    gave_up: AtomicBool,
    left_behind: AtomicBool,
    outcome: Mutex<Outcome>,
}

enum Outcome {
    Waiting(CloseFuture<Option<OwnerOutcome>>),
    Looking,
    Ended(Option<OwnerOutcome>),
}
