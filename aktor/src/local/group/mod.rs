mod driver;
mod impls;
mod shutdown;

use super::*;
use crate::{
    AktorFailureInput, CloseRecord, FailureId, StopCause,
    start_context::{Member, Observer},
};
use alloc::{string::String, vec::Vec};
use clock::AktorGroupClock;
use core::{future::poll_fn, time::Duration};
pub(super) use driver::{capture, contain};

pub struct AktorGroup<Clock: AktorGroupClock> {
    stop_on_drop: bool,
    spawner: Option<crate::setup::kind::LocalSpawner>,
    rejected: Option<RejectedDriver>,
    control: Rc<Control<Clock>>,
    member: Member,
    owners: Rc<RefCell<Vec<Entry>>>,
}

type RejectedDriver = Rc<RefCell<Option<LocalFuture<'static, CloseRecord>>>>;

pub struct AktorKillSwitch<Clock: AktorGroupClock> {
    control: Rc<Control<Clock>>,
    member: Member,
}

struct Control<Clock: AktorGroupClock> {
    root: crate::ActorId,
    stopping: Cell<bool>,
    observer: Cell<Observer>,
    ended_early: Cell<Option<StopCause>>,
    ended_task: RefCell<Option<String>>,
    listening: Cell<bool>,
    driver_loss: Cell<Option<FailureId>>,
    final_hook: RefCell<Option<ShutdownFuture>>,
    shutdown_hook: RefCell<Option<ShutdownHook>>,
    polling_final: Cell<bool>,
    grace: Option<Duration>,
    deadline: Cell<Option<Clock::Deadline>>,
    turn: Cell<Option<Turn>>,
    frozen: core::cell::OnceCell<CloseRecord>,
    published: Cell<bool>,
    on_failure: fn((crate::AktorFailure, String)),
    warned: RefCell<alloc::collections::BTreeSet<&'static core::panic::Location<'static>>>,
    changed: Event,
    report: RefCell<crate::Recorder>,
    tasks: work::Tasks,
    job_owners: RefCell<Vec<Weak<Completion>>>,
}

#[derive(Clone, Copy)]
struct Turn {
    actor: crate::ActorId,
    ending: bool,
}

type ShutdownFuture = LocalFuture<'static, ()>;
type ShutdownHook = Box<dyn FnOnce(CloseRecord) -> ShutdownFuture>;

struct Driver<Clock: AktorGroupClock> {
    kill: AktorKillSwitch<Clock>,
    owners: Rc<RefCell<Vec<Entry>>>,
}

struct Entry {
    id: crate::ActorId,
    name: String,
    kind: crate::AktorExecution,
    shared: Keep,
    owner: LocalFuture<'static, ()>,
    finished: bool,
}
