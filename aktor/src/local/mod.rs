pub use crate::delivery::AktorDeliveryError;

pub use crate::AktorShutdownReport;
pub mod clock;
pub mod hooks;
#[cfg(feature = "std")]
pub(crate) mod panic;

mod dispatch;
pub(crate) mod event;
pub(crate) use event::wake;
mod group;
mod impls;
mod jobs;
mod latest;
pub use jobs::LocalJob;
mod opaque_dispatch;
mod request;
pub(crate) mod services;
mod signal;

#[cfg(any(
    all(
        any(feature = "tokio", feature = "std_thread"),
        not(target_family = "wasm")
    ),
    all(
        any(feature = "browser_local", feature = "wasm_browser_workers"),
        target_family = "wasm",
        target_os = "unknown"
    )
))]
pub use crate::setup::definition::LocalDefinition as AktorDefinition;
pub use group::AktorGroup;
pub(crate) use group::AktorKillSwitch;
#[cfg(feature = "embassy_cross_core")]
pub(crate) use group::OwnerStatus;
pub use impls::channel;
pub(crate) use impls::closed_channel;
/// Drive a custom local inbox until its mailbox closes.
pub use impls::runner::serve;
#[cfg(all(
    feature = "browser_local",
    target_family = "wasm",
    target_os = "unknown"
))]
pub(crate) use impls::runner::serve_browser;
/// Drive a custom inbox using its host clock.
pub use impls::runner::serve_on;
pub use impls::runner::{AktorCustomCall, AktorInbox};
pub use latest::{LatestResults, LatestSender};
pub use request::{RequestCast, RequestSend};

use crate::{
    message::{AktorStateError, LocalFuture},
    operation::Operation,
};
use alloc::{
    boxed::Box,
    collections::VecDeque,
    rc::{Rc, Weak},
    string::String,
};
use core::{
    cell::{Cell, RefCell},
    future::Future,
    marker::PhantomData,
    task::{Poll, Waker},
};
use er::*;
use event::Event;
pub(crate) use signal::StopSignal;

/// A local handle. The queue and state stay on the executor where the owner runs.
pub struct Handle<
    S,
    Role = (),
    Clock = (),
    End = core::convert::Infallible,
    Member = crate::ActorId,
> {
    membership: Member,
    inner: Rc<Inner<S>>,
    result: OwnerResult<End>,
    role: PhantomData<fn() -> (Role, Clock)>,
}

pub struct WeakHandle<
    S,
    Role = (),
    Clock = (),
    End = core::convert::Infallible,
    Member = crate::ActorId,
> {
    membership: Member,
    inner: Weak<Inner<S>>,
    result: Weak<Published<End>>,
    role: PhantomData<fn() -> (Role, Clock)>,
}

/// Move this into one application task and await run or run_with there.
/// Keep a completion first if you want the original typed failure data.
/// The standalone local mailbox owner. Its host drives the mailbox future.
pub struct Owner<S, E = core::convert::Infallible> {
    pub hooks: hooks::CallHooks<S>,
    inner: Rc<OwnerState<S, E>>,
}

/// The result of a standalone local owner, including its cleanup.
pub struct Completion<E> {
    inner: Rc<Completed>,
    result: OwnerResult<E>,
}

#[must_use = "await the request, or explicitly send or cast it"]
pub struct Request<'a, S, O, Role = (), Clock = (), End = core::convert::Infallible> {
    inner: &'a Inner<S>,
    role: PhantomData<fn() -> (Role, End)>,
    operation: Operation,
    call: Option<Box<dyn request::Prepared<S, O>>>,
    reply: Option<Reply<O, Clock>>,
    space: Option<event::Listener<'a>>,
    submitted: bool,
}

#[must_use = "await the reply to receive the operation's result"]
pub struct Reply<O, Clock = ()> {
    clock: PhantomData<fn() -> Clock>,
    taken: bool,
    answer: Rc<Answer<O>>,
}

/// A standalone local mailbox and the owner its host drives.
pub type Channel<S, E = core::convert::Infallible, Clock = ()> =
    (Handle<S, (), Clock, E, ()>, Owner<S, E>);

#[derive(Er)]
pub enum OwnerError<E = ()> {
    Setup(#[er(fmt_skip)] E),
    SetupDiagnostic { id: crate::FailureId },
    SetupPanic,
    Cleanup(#[er(fmt_skip)] E),
    CleanupFailure { id: Option<crate::FailureId> },
    Runner,
    Cancelled,
}

#[derive(Er)]
pub enum RunnerError {
    Failed,
    StoppedBeforeDraining,
    DiscardedCall,
}

type OwnerFailure = crate::report::Stored<OwnerError>;
type Observed<E> = (Rc<OwnerError<E>>, OwnerFailure);

/// The original local lifecycle error, shared between typed observers.
#[derive(Er)]
#[non_exhaustive]
pub struct SharedOwnerError<E> {
    #[er(source)]
    pub cause: Rc<OwnerError<E>>,
    pub later: alloc::vec::Vec<Rc<OwnerError<E>>>,
}

struct Published<E> {
    outcome: RefCell<Option<Result<(), Observed<E>>>>,
    later: RefCell<alloc::vec::Vec<Rc<OwnerError<E>>>>,
}

type OwnerResult<E> = Rc<Published<E>>;

struct OwnerState<S, E> {
    mailbox: Rc<Inner<S>>,
    result: OwnerResult<E>,
}
impl<S, E> core::ops::Deref for OwnerState<S, E> {
    type Target = Inner<S>;

    fn deref(&self) -> &Self::Target {
        &self.mailbox
    }
}

struct Inner<S> {
    queue: RefCell<VecDeque<Message<S>>>,
    services: RefCell<services::Services<Message<S>>>,
    prefer_service: Cell<bool>,
    sessions: RefCell<alloc::vec::Vec<Weak<dyn Fn() -> bool>>>,
    prune_at: Cell<usize>,
    open: Cell<bool>,
    /// Shutdown gave up on the calls, `end` still runs.
    cancelled: Cell<bool>,
    handles: Cell<usize>,
    capacity: usize,
    jobs: jobs::Jobs,
    owner_waker: RefCell<Option<Waker>>,
    space: Event,
    closed: Event,
    completion: Rc<Completed>,
}

struct Completed {
    #[cfg(aktor_host_producer)]
    producer: core::num::NonZeroU128,
    group: RefCell<Option<(Rc<str>, crate::AktorExecution, StopSignal)>>,
    lost: core::cell::OnceCell<crate::Delivery>,
    refused: core::cell::OnceCell<crate::Delivery>,
    returned: RefCell<alloc::vec::Vec<crate::Delivery>>,
    init: Cell<crate::InitState>,
    cleanup_completed: Cell<bool>,
    ready: RefCell<Option<Result<(), Observed<()>>>>,
    diagnostics: Rc<RefCell<alloc::vec::Vec<OwnerFailure>>>,
    /// Shutdown's cancel stopped it while calls were still going.
    cut_call: Cell<bool>,
    /// `end` used up its grace and got dropped.
    ran_out: Cell<bool>,
    changed: Event,
}

struct CompletionGuard<'a, S, E> {
    inner: &'a OwnerState<S, E>,
    failure: Option<Observed<E>>,
    armed: bool,
}

struct Message<S> {
    operation: Operation,
    job: Box<dyn Job<S>>,
}

trait Job<S> {
    fn service_id(&self) -> Option<usize> {
        None
    }

    fn run<'s>(
        &'s mut self,
        state: &'s mut S,
        hooks: &'s mut hooks::CallHooks<S>,
        operation: Operation,
    ) -> LocalFuture<'s, ()>;
}

struct Call<F, I, O> {
    function: Option<(F, I)>,
    answer: Option<Rc<Answer<O>>>,
}

struct Answer<O> {
    completion: Rc<Completed>,
    result: RefCell<AnswerState<O>>,
}

enum AnswerState<O> {
    Waiting(Option<Waker>),
    Ready(Result<O, Option<crate::Delivery>>),
    Abandoned,
    Consumed,
}

impl<S, Role, Clock, End, Member> Handle<S, Role, Clock, End, Member> {
    fn with_membership<T>(&self, membership: T) -> Handle<S, Role, Clock, End, T> {
        self.inner.handles.set(self.inner.handles.get() + 1);

        Handle {
            inner: self.inner.clone(),
            result: self.result.clone(),
            membership,
            role: PhantomData,
        }
    }
}
