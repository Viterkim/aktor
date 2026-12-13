pub use crate::delivery::AktorDeliveryError;

pub(crate) mod event;

mod dispatch;
mod impls;
mod latest;
mod request;

pub(crate) use impls::RunErr;
#[cfg(all(
    feature = "wasm_threads",
    target_family = "wasm",
    target_feature = "atomics"
))]
pub(crate) use impls::browser_channel;
#[cfg(any(feature = "embassy_cross_core", test))]
pub(crate) use impls::channel;
pub(crate) use impls::closed_channel;
pub use latest::{AktorCrossCoreLatestResults, AktorCrossCoreLatestSender};
pub use request::{RequestCast, RequestSend};

#[cfg(all(
    feature = "wasm_threads",
    target_family = "wasm",
    target_feature = "atomics"
))]
use crate::threads::lock::Mutex;
use crate::{
    local::{Calls, hooks::CallHooks},
    message::LocalFuture,
    operation::AktorOperation,
};
use alloc::{boxed::Box, collections::VecDeque, rc::Rc, string::String, vec::Vec};
use core::{cell::RefCell, marker::PhantomData, task::Waker};
#[cfg(not(all(
    feature = "wasm_threads",
    target_family = "wasm",
    target_feature = "atomics"
)))]
use embassy_sync::blocking_mutex::{Mutex, raw::CriticalSectionRawMutex};
use er::*;
use event::{Event, Listener};
use portable_atomic::{AtomicBool, Ordering};
use portable_atomic_util::{Arc, Weak};

#[cfg(not(all(
    feature = "wasm_threads",
    target_family = "wasm",
    target_feature = "atomics"
)))]
type Lock<T> = Mutex<CriticalSectionRawMutex, RefCell<T>>;
#[cfg(all(
    feature = "wasm_threads",
    target_family = "wasm",
    target_feature = "atomics"
))]
type Lock<T> = Mutex<RefCell<T>>;

pub struct AktorCrossCore<S, Role = (), Member = crate::ActorId> {
    membership: Member,
    inner: Arc<Inner<S>>,
    role: PhantomData<fn() -> Role>,
}

pub struct WeakHandle<S, Role = (), Member = crate::ActorId> {
    membership: Member,
    inner: Weak<Inner<S>>,
    role: PhantomData<fn() -> Role>,
}

pub(crate) struct Control<S> {
    inner: Arc<Inner<S>>,
}

pub struct Owner<S> {
    pub hooks: CallHooks<S>,
    inner: Arc<Inner<S>>,
    supervisor: Option<Supervisor>,
    local: PhantomData<Rc<()>>,
    intervals: Vec<Interval>,
    interval_cursor: usize,
    work_cursor: usize,
    armed: bool,
}

#[derive(Clone, Copy, Er)]
pub enum OwnerError {
    Setup,
    Completion,
}

type OwnerFailure = crate::report::Stored<impls::RunErr>;

#[derive(Clone)]
pub struct Completion {
    status: Arc<Status>,
}

#[must_use = "await the request, push it, send it or cast it"]
pub struct AktorCrossCoreRequest<'a, S, I, O, Role = ()> {
    inner: &'a Inner<S>,
    role: PhantomData<fn() -> Role>,
    operation: AktorOperation,
    pending: Option<Box<request::Call<S, I, O>>>,
    reply: Option<AktorCrossCoreReply<O>>,
    changed: Option<Listener>,
    submitted: bool,
}

#[must_use = "await the reply to receive the operation's result"]
pub struct AktorCrossCoreReply<O> {
    closed: Option<Listener>,
    answer: Arc<Answer<O>>,
    taken: bool,
}

struct Inner<S> {
    #[cfg(aktor_host_producer)]
    producer: core::num::NonZeroU128,
    queue: Lock<Queue<S>>,
    completed: AtomicBool,
    space: Arc<Event>,
    status: Arc<Status>,
}

struct Queue<S> {
    owner: Option<Waker>,
    open: bool,
    cancelled: bool,
    handles: usize,
    grace: Option<core::time::Duration>,
    stuck: Option<crate::report::Stuck>,
    #[cfg(all(
        feature = "wasm_threads",
        target_family = "wasm",
        target_feature = "atomics"
    ))]
    thread: Option<(String, crate::AktorKillSwitch)>,
    ordinary: Calls<Message<S>>,
    services: VecDeque<Message<S>>,
}

#[derive(Clone)]
struct Supervisor {
    name: String,
    kind: crate::AktorExecution,
    kill: crate::local::StopSignal,
}

struct Status {
    state: Lock<State>,
    changed: Arc<Event>,
}

struct State {
    returned: Vec<crate::Delivery>,
    lost: Option<crate::Delivery>,
    refused: Option<crate::Delivery>,
    cut_call: bool,
    ran_out: bool,
    init: crate::InitState,
    cleanup_completed: bool,
    group_stopped: bool,
    closing: bool,
    finishing: bool,
    ready: Option<Result<(), OwnerFailure>>,
    completed: Option<Result<(), OwnerFailure>>,
    diagnostics: Vec<OwnerFailure>,
    #[cfg(feature = "std")]
    pending_drops: Option<Vec<OwnerFailure>>,
    #[cfg(feature = "std")]
    saved: Option<OwnerFailure>,
    #[cfg(feature = "std")]
    phase: Option<Activity>,
    cleanup_failure: Option<OwnerFailure>,
}

#[cfg(feature = "std")]
#[derive(Clone)]
enum Activity {
    Phase(crate::AktorPhase),
    Call(AktorOperation),
}

struct Message<S> {
    operation: AktorOperation,
    job: Box<dyn Job<S>>,
}

trait Job<S>: Send {
    fn run<'a>(
        &'a mut self,
        state: &'a mut S,
        hooks: &'a mut CallHooks<S>,
        operation: AktorOperation,
    ) -> LocalFuture<'a, ()>;
}

struct Answer<O> {
    status: Arc<Status>,
    result: Lock<AnswerState<O>>,
}

enum AnswerState<O> {
    Waiting(Option<Waker>),
    Ready(Result<O, Option<crate::Delivery>>),
    Abandoned,
    Consumed,
}

struct Interval {
    every: core::time::Duration,
    callback: usize,
    ready: bool,
    timer: Option<LocalFuture<'static, ()>>,
}

enum Work<S> {
    Message(Message<S>),
    Interval(usize),
}

impl<S, Role, Member> AktorCrossCore<S, Role, Member> {
    fn with_membership<T>(&self, membership: T) -> AktorCrossCore<S, Role, T> {
        self.inner
            .queue
            .lock(|queue| queue.borrow_mut().handles += 1);
        AktorCrossCore {
            inner: self.inner.clone(),
            membership,
            role: PhantomData,
        }
    }
}
