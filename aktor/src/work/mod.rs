mod impls;
#[cfg(aktor_dedicated)]
mod timing;

#[cfg(aktor_dedicated)]
pub use timing::AktorTaskTiming;

#[cfg(aktor_threads)]
use core::time::Duration;

use crate::{
    ActorId, AktorAtStop, AktorExecution, AktorFailureInput, AktorFailureSource, AktorIfItEnds,
    AktorStops,
    group::{WeakKill, shutdown::Timer},
    lock::{Mutex, SetOnce},
    setup::work::Ending,
    slot::StopBells,
    stopping::{SendCallback, StopFlag},
};
use alloc::string::String;
#[cfg(not(target_family = "wasm"))]
use alloc::vec::Vec;
use core::{
    cell::Cell,
    mem::ManuallyDrop,
    panic::Location,
    sync::atomic::{AtomicBool, AtomicU8},
};
use er::*;
use std::{
    sync::{Arc, Weak},
    thread::LocalKey,
};

#[cfg(aktor_dedicated)]
use crate::group::CloseFuture;
#[cfg(target_family = "wasm")]
use crate::group::Instant;
#[cfg(not(target_family = "wasm"))]
use std::{thread::JoinHandle, time::Instant};

#[cfg(aktor_threads)]
pub(crate) const WATCH_INTERVAL: Duration = Duration::from_millis(32);

#[cfg(aktor_threads)]
pub(crate) struct Unavailable {
    since: Instant,
    now: Instant,
}

#[cfg(aktor_threads)]
impl Unavailable {
    pub fn all(workers: impl Iterator<Item = Option<Instant>>) -> Option<Self> {
        let mut since = None;
        for worker in workers {
            since = since.max(Some(worker?));
        }
        Some(Self {
            since: since?,
            now: Instant::now(),
        })
    }

    pub fn expired(&self, queued: Option<Instant>) -> bool {
        // Neither the queue nor the last worker alone tells us how long this call had no worker.
        let since = queued.map_or(self.since, |at| at.max(self.since));
        self.now.saturating_duration_since(since) >= WATCH_INTERVAL
    }
}

#[cfg(aktor_threads)]
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Pool {
    Wait,
    Leave,
    PlainWait,
    PlainLeave,
    #[cfg(aktor_browser_threads)]
    Shared,
}

#[cfg(aktor_threads)]
impl Pool {
    pub(crate) const MANAGED: [Self; 4] =
        [Self::Wait, Self::Leave, Self::PlainWait, Self::PlainLeave];

    #[cfg(aktor_browser_threads)]
    pub(crate) fn most(self, workers: usize) -> usize {
        match self {
            Self::Wait | Self::PlainWait => workers * 2,
            // A dead network drive hangs just as many reads on two cores.
            Self::Leave | Self::PlainLeave => 16,
            Self::Shared => workers,
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct WorkRules {
    pub stops: AktorStops,
    pub if_it_ends: AktorIfItEnds,
    pub at_stop: AktorAtStop,
    pub blind: bool,
}

pub struct Work {
    pub name: String,
    pub kind: AktorExecution,
    pub id: ActorId,
    pub caller: &'static Location<'static>,
    pub stops: AktorStops,
    pub if_it_ends: AktorIfItEnds,
    group: Mutex<Option<WeakKill>>,
    app: Option<WeakKill>,
    app_line: Option<ErSrcLocation>,
    pub at_stop: AktorAtStop,
    blind: bool,
    pub stop: StopFlag<SendCallback>,
    pub finished: StopFlag<SendCallback>,
    at_cut: StopFlag<SendCallback>,
    #[cfg(not(target_family = "wasm"))]
    callbacks_finished: StopFlag<SendCallback>,
    body: AtomicU8,
    cut_observed: AtomicBool,
    #[cfg(any(aktor_dedicated, aktor_browser_threads))]
    blocking: AtomicBool,
    abort_reason: Mutex<Option<WorkAbort>>,
    timeout_reported: AtomicBool,
    settled: AtomicBool,
    ending: SetOnce<Weak<Ending>>,
    joined: AtomicBool,
    times: Mutex<Option<StopTimes>>,
    #[cfg(aktor_dedicated)]
    timing: std::sync::OnceLock<Box<timing::Timing>>,
    #[cfg(aktor_browser_threads)]
    pub(crate) worker_crash: SetOnce<crate::AktorWorkerCrash>,
    report: Mutex<String>,
    pub stop_bells: StopBells,
    #[cfg(not(target_family = "wasm"))]
    pub threads: Mutex<Vec<JoinHandle<()>>>,
    #[cfg(not(target_family = "wasm"))]
    retry_join: AtomicBool,
    #[cfg(aktor_dedicated)]
    deferred_shutdowns: Mutex<Vec<CloseFuture<()>>>,
}

#[cfg(aktor_browser_threads)]
#[derive(Er)]
pub(crate) struct ThreadTrapped {
    pub error: crate::js::JsData,
}

pub(crate) type WorkFailure = ErTree<AktorFailureSource<()>>;

pub type EarlyEndCallback = Box<dyn FnOnce() -> bool + Send>;

enum EarlyEnd {
    Run(EarlyEndCallback),
    Nothing,
    BodyReturned,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WorkAbort {
    OwnerClosed,
    #[cfg(aktor_browser_threads)]
    StarterCrashed(String),
}

#[derive(Clone, Copy)]
struct StopTimes {
    requested_at: Instant,
    deadline: Option<Instant>,
    cut: Option<Instant>,
}

pub struct UntilCut {
    work: Arc<Work>,
    stopping: Option<usize>,
    cutting: Option<usize>,
    timer: Option<Timer>,
}

#[cfg(all(any(aktor_dedicated, aktor_browser_threads), panic = "unwind"))]
pub struct WokenAtStop {
    work: Arc<Work>,
    id: Option<usize>,
}

#[cfg(all(any(aktor_dedicated, aktor_browser_threads), panic = "unwind"))]
pub struct NoAnswer;

pub struct Inside {
    outer: Option<Arc<Work>>,
    #[cfg(any(aktor_threads, feature = "bevy"))]
    _actor: crate::owner_tasks::ActorContextGuard,
    #[cfg(feature = "local")]
    _local: crate::stopping::LocalContextGuard,
}

struct CallbackGuard(Option<Arc<Work>>);

#[cfg(aktor_dedicated)]
pub struct ThreadGuard(Option<Arc<Work>>);

type WorkKey = LocalKey<Cell<Option<ManuallyDrop<Arc<Work>>>>>;

#[cfg(aktor_dedicated)]
pub(crate) fn current_thread_id() -> std::thread::ThreadId {
    std::thread_local! {
        static ID: std::thread::ThreadId = std::thread::current().id();
    }

    ID.with(|id| *id)
}

std::thread_local! {
    static CURRENT: Cell<Option<ManuallyDrop<Arc<Work>>>> = const { Cell::new(None) };
    // Using `CURRENT` in `end` or `on_stop` would make every wait return `Stopped`.
    static CALLBACK: Cell<Option<ManuallyDrop<Arc<Work>>>> = const { Cell::new(None) };
    // Tasks spawned on this thread's runtime can be polled and dropped without `CURRENT`.
    static THREAD: Cell<Option<ManuallyDrop<Arc<Work>>>> = const { Cell::new(None) };
}

fn swap(key: &'static WorkKey, work: Option<Arc<Work>>) -> Option<Arc<Work>> {
    key.replace(work.map(ManuallyDrop::new))
        .map(ManuallyDrop::into_inner)
}

fn with_work<T>(key: &'static WorkKey, run: impl FnOnce(Option<&Arc<Work>>) -> T) -> T {
    let work = key.take();
    let result = run(work.as_deref());

    key.set(work);
    result
}
