use crate::start_context::Observer;
mod driver;
mod impls;
mod shutdown;

use crate::AktorShutdownReport;

use super::*;
use crate::{AktorFailureInput, FailureId, OwnerExit, OwnerOutcome, StopCause};
use alloc::{string::String, vec::Vec};
use clock::AktorGroupClock;
use core::{future::poll_fn, ops::AsyncFnOnce, time::Duration};

pub struct AktorGroup<Clock: AktorGroupClock> {
    stop_on_drop: bool,
    spawner: Option<crate::setup::kind::LocalSpawner>,
    rejected: Option<RejectedDriver>,
    control: Rc<Control<Clock>>,
    startup_failure: crate::start_context::Registration<Rc<Cell<Option<FailureId>>>>,
    owners: Rc<RefCell<Vec<Entry>>>,
}

type RejectedDriver = Rc<RefCell<Option<LocalFuture<'static, AktorShutdownReport>>>>;

pub struct AktorKillSwitch<Clock: AktorGroupClock> {
    control: Rc<Control<Clock>>,
    startup_failure: crate::start_context::Registration<Rc<Cell<Option<FailureId>>>>,
}

struct Control<Clock: AktorGroupClock> {
    root: crate::ActorId,
    stopping: Cell<bool>,
    observer: Cell<Observer>,
    listening: Cell<bool>,
    driver_loss: Cell<Option<FailureId>>,
    final_hook: RefCell<Option<ShutdownFuture>>,
    shutdown_hook: RefCell<Option<ShutdownHook>>,
    polling_final: Cell<bool>,
    grace: Duration,
    deadline: Cell<Option<Deadlines<Clock::Deadline>>>,
    owner_deadline: Cell<Option<(crate::ActorId, Clock::Deadline)>>,
    owners_count: Cell<u32>,
    frozen: core::cell::OnceCell<AktorShutdownReport>,
    published: Cell<bool>,
    changed: Event,
    report: RefCell<crate::Recorder>,
}

/// Both are taken when the close starts, a clock's deadline has no way to add time to it later.
#[derive(Clone, Copy)]
struct Deadlines<D> {
    close: D,
    /// Where `on_close` has to be done when the close ran past `close`.
    callback: D,
}

type ShutdownFuture = LocalFuture<'static, ()>;
type ShutdownHook = Box<dyn FnOnce(AktorShutdownReport) -> ShutdownFuture>;

struct Driver<Clock: AktorGroupClock> {
    control: Rc<Control<Clock>>,
    owners: Rc<RefCell<Vec<Entry>>>,
}

pub(crate) enum CleanupStatus {
    Returned,
    Interrupted,
}
impl From<bool> for CleanupStatus {
    fn from(returned: bool) -> Self {
        if returned {
            Self::Returned
        } else {
            Self::Interrupted
        }
    }
}

pub(crate) struct OwnerStatus {
    pub cleanup: CleanupStatus,
    pub ran_past_grace: bool,
    pub init: crate::InitState,
}

struct Entry {
    id: crate::ActorId,
    status: Box<dyn Fn() -> OwnerStatus>,
    name: String,
    kind: crate::AktorExecution,
    shutdown: Box<dyn Fn()>,
    /// Drops the running calls once the actor's grace is up, `end` still runs.
    cancel: Option<Box<dyn Fn()>>,
    owner: LocalFuture<'static, Option<AktorFailureInput>>,
    finished: bool,
}
