mod impls;

use crate::{
    ActorId, AktorAtStop, AktorExecution, AktorFailureInput, AktorFailureSource, AktorLife,
    group::{WeakKill, shutdown::Timer, turns::Turns},
    lock::{Mutex, SetOnce},
    slot::WaitedOn,
    stopping::{SendCallback, StopFlag},
};
use alloc::string::String;
#[cfg(not(target_family = "wasm"))]
use alloc::vec::Vec;
use core::{
    cell::Cell, mem::ManuallyDrop, panic::Location, sync::atomic::AtomicBool, time::Duration,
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

pub struct Work {
    pub name: String,
    pub kind: AktorExecution,
    pub id: ActorId,
    pub caller: &'static Location<'static>,
    pub life: AktorLife,
    group: Mutex<WeakKill>,
    pub at_stop: AktorAtStop,
    pub grace: Duration,
    pub stop: StopFlag<SendCallback>,
    pub over: StopFlag<SendCallback>,
    at_cut: StopFlag<SendCallback>,
    #[cfg(not(target_family = "wasm"))]
    called: StopFlag<SendCallback>,
    ran: AtomicBool,
    heard: AtomicBool,
    #[cfg(any(aktor_dedicated, aktor_browser_threads))]
    blocking: AtomicBool,
    fate: Mutex<Option<Fate>>,
    late: AtomicBool,
    /// The body is through, `end` may still run.
    done: AtomicBool,
    named: AtomicBool,
    /// `end` is through too, its threads can still be there.
    settled: AtomicBool,
    ending: SetOnce<Weak<dyn GivesUp>>,
    /// Its threads are gone too. When the app gives up on a work it's `over` without this.
    gone: AtomicBool,
    times: Mutex<Option<Times>>,
    pub turns: Arc<Turns>,
    said: Mutex<String>,
    asked: AtomicBool,
    unheard: Mutex<Option<crate::group::telling::Told>>,
    pub waited_on: WaitedOn,
    #[cfg(not(target_family = "wasm"))]
    pub threads: Mutex<Vec<JoinHandle<()>>>,
    /// Closing an app or runner from in here when there was no thread for that. It waits for this work, so it has to
    /// come after it.
    #[cfg(aktor_dedicated)]
    closes: Mutex<Vec<CloseFuture<()>>>,
}

#[cfg(aktor_browser_threads)]
#[derive(Er)]
pub(crate) struct ThreadTrapped {
    pub error: crate::js::JsData,
}

pub(crate) type Trouble = ErTree<AktorFailureSource<()>>;

/// False when the body came back first, then somebody else runs `end`.
pub type TellsEnd = Box<dyn FnOnce() -> bool + Send>;

pub enum GaveUp {
    Tells(TellsEnd),
    Nothing,
    /// Only for a `CantStop`. Its body came back in this moment, so its `end` runs already.
    CameBack,
}

pub(crate) trait GivesUp: Send + Sync {
    /// The body still runs, what you get runs `end` beside it. You get the trouble back when somebody else has `end`
    /// already.
    fn leave_body(self: Arc<Self>, trouble: Trouble) -> Result<TellsEnd, Trouble>;

    fn leave_end(&self, trouble: Trouble);

    #[cfg(aktor_browser_threads)]
    fn trapped(&self, trouble: Trouble);
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Fate {
    TooLate,
    #[cfg(aktor_browser_threads)]
    StarterCrashed(String),
}

#[derive(Clone, Copy)]
struct Times {
    asked: Instant,
    cut: Instant,
}

/// Ready when the work's time is over, and again on every poll after that.
pub struct UntilCut {
    work: Arc<Work>,
    stopping: Option<usize>,
    cutting: Option<usize>,
    timer: Option<(Instant, Timer)>,
}

#[cfg(all(any(aktor_dedicated, aktor_browser_threads), panic = "unwind"))]
pub struct WokenAtStop {
    work: Arc<Work>,
    id: Option<usize>,
}

/// A blocking body panics with this when it's stopped in a call that never gets an answer.
#[cfg(all(any(aktor_dedicated, aktor_browser_threads), panic = "unwind"))]
pub struct NoAnswer;

pub struct Inside {
    outer: Option<Arc<Work>>,
    #[cfg(any(aktor_threads, feature = "bevy"))]
    _actor: crate::owner_tasks::Visible,
    #[cfg(feature = "local")]
    _local: crate::stopping::Aside,
}

struct Beside(Option<Arc<Work>>);

#[cfg(aktor_dedicated)]
pub struct HasThread(Option<Arc<Work>>);

type Here = LocalKey<Cell<Option<ManuallyDrop<Arc<Work>>>>>;

std::thread_local! {
    // `ManuallyDrop` because every wait on a slot or bell looks in here, and a thread local with a destructor checks
    // first that it's registered.
    static CURRENT: Cell<Option<ManuallyDrop<Arc<Work>>>> = const { Cell::new(None) };
    // Set while its `end` or an `on_stop` callback runs. In `CURRENT` every wait in there would say `Stopped`.
    static BESIDE: Cell<Option<ManuallyDrop<Arc<Work>>>> = const { Cell::new(None) };
    // Set as long as the thread is there for one work. What the body spawned on its own runtime gets polled and dropped
    // without `CURRENT`.
    static THREAD: Cell<Option<ManuallyDrop<Arc<Work>>>> = const { Cell::new(None) };
}

fn swap(here: &'static Here, work: Option<Arc<Work>>) -> Option<Arc<Work>> {
    here.replace(work.map(ManuallyDrop::new))
        .map(ManuallyDrop::into_inner)
}

fn look<T>(here: &'static Here, look: impl FnOnce(Option<&Arc<Work>>) -> T) -> T {
    let work = here.take();
    let seen = look(work.as_deref());

    here.set(work);
    seen
}
