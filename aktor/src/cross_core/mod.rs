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
pub use impls::channel;
pub(crate) use impls::closed_channel;
pub use latest::{LatestResults, LatestSender};
pub use request::{RequestCast, RequestSend};

#[cfg(all(
    feature = "wasm_threads",
    target_family = "wasm",
    target_feature = "atomics"
))]
use crate::threads::lock::Mutex;
use crate::{local::hooks::CallHooks, message::LocalFuture, operation::Operation};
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

/// Callers can transfer this handle. State and operation futures stay on the owner.
pub struct Handle<S, Role = (), Member = crate::ActorId> {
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
impl<S> Clone for Control<S> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }
}
impl<S> Control<S> {
    pub(crate) fn shutdown(&self) {
        self.inner.close();
    }

    pub(crate) fn cancel_calls(&self) {
        self.inner.cancel_calls();
    }

    #[cfg(all(
        feature = "wasm_threads",
        target_family = "wasm",
        target_os = "unknown",
        target_feature = "atomics"
    ))]
    pub(crate) fn completion(&self) -> Completion {
        Completion {
            status: self.inner.status.clone(),
        }
    }

    #[cfg(all(
        feature = "wasm_threads",
        target_family = "wasm",
        target_os = "unknown",
        target_feature = "atomics"
    ))]
    pub(crate) fn finish_failed(&self, failure: ErTree<RunErr>, delivery: crate::Delivery) {
        let failure = failure.into();

        // A close or discard panic is in the diagnostics already. It mustn't stop the page's
        // monitor before it sends retirement.
        #[cfg(feature = "std")]
        if let Err(payload) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            self.inner.teardown(Err(failure), Some(delivery))
        })) {
            crate::panic::dispose_with(payload, |nested| self.inner.status.secondary(nested));
        }
        #[cfg(not(feature = "std"))]
        self.inner.teardown(Err(failure), Some(delivery));
    }
}

/// The host runs this end of a cross core mailbox.
pub struct Owner<S> {
    pub hooks: CallHooks<S>,
    inner: Arc<Inner<S>>,
    supervisor: Option<Supervisor>,
    local: PhantomData<Rc<()>>,
    intervals: Vec<Interval>,
    interval_cursor: usize,
    work_cursor: usize,
    /// The cancellation guard. Until `run_prepared`'s teardown finished, dropping the owner
    /// tears it down as cancelled.
    armed: bool,
}

#[derive(Clone, Copy, Er)]
pub enum OwnerError {
    Setup,
    Completion,
}

type OwnerFailure = crate::report::Stored<impls::RunErr>;

#[derive(Clone)]
/// The result of a cross core owner finishing.
pub struct Completion {
    status: Arc<Status>,
}

#[must_use = "await the request, or explicitly send or cast it"]
pub struct Request<'a, S, I, O, Role = ()> {
    inner: &'a Inner<S>,
    role: PhantomData<fn() -> Role>,
    operation: Operation,
    pending: Option<Box<request::Call<S, I, O>>>,
    reply: Option<Reply<O>>,
    changed: Option<Listener>,
    submitted: bool,
}

#[must_use = "await the reply to receive the operation's result"]
pub struct Reply<O> {
    closed: Option<Listener>,
    answer: Arc<Answer<O>>,
    taken: bool,
}

struct Inner<S> {
    #[cfg(aktor_host_producer)]
    producer: core::num::NonZeroU128,
    queue: Lock<Queue<S>>,
    capacity: usize,
    space: Arc<Event>,
    status: Arc<Status>,
}

struct Queue<S> {
    owner: Option<Waker>,
    open: bool,
    /// Set when shutdown cuts the running call, the owner stops serving and runs `end`.
    cancelled: bool,
    handles: usize,
    ordinary: VecDeque<Message<S>>,
    services: crate::local::services::Services<Message<S>>,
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
    /// `end` ran out of its grace and got dropped.
    ran_out: bool,
    init: crate::InitState,
    cleanup_completed: bool,
    /// The group lives on one thread or core, it says so here once it starts closing.
    group_stopped: bool,
    closing: bool,
    finishing: bool,
    ready: Option<Result<(), OwnerFailure>>,
    completed: Option<Result<(), OwnerFailure>>,
    diagnostics: Vec<OwnerFailure>,
    #[cfg(feature = "std")]
    pending_drops: Option<Vec<OwnerFailure>>,
    /// A standalone owner's first panic that nobody could take, it folds into the result.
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
    Call(Operation),
}

struct Message<S> {
    operation: Operation,
    job: Box<dyn Job<S>>,
}

trait Job<S>: Send {
    fn service_id(&self) -> Option<usize> {
        None
    }

    fn run<'a>(
        &'a mut self,
        state: &'a mut S,
        hooks: &'a mut CallHooks<S>,
        operation: Operation,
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

impl<S, Role, Member> Handle<S, Role, Member> {
    fn with_membership<T>(&self, membership: T) -> Handle<S, Role, T> {
        self.inner
            .queue
            .lock(|queue| queue.borrow_mut().handles += 1);
        Handle {
            inner: self.inner.clone(),
            membership,
            role: PhantomData,
        }
    }
}
