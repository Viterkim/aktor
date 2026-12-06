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
#[cfg(aktor_browser_local)]
pub(crate) use jobs::JobFrom;
#[cfg(feature = "std")]
pub(crate) use jobs::Jobs;
pub use jobs::LocalJob;
mod opaque_dispatch;
mod request;
pub(crate) mod services;
mod signal;

pub use crate::setup::definition::LocalDefinition as AktorDefinition;
pub use group::AktorGroup;
pub(crate) use group::AktorKillSwitch;
#[cfg(feature = "embassy_cross_core")]
pub(crate) use group::OwnerStatus;
pub(crate) use impls::channel;
pub(crate) use impls::closed_channel;
pub use impls::runner::serve;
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
pub struct Handle<S, Role = (), Clock = (), Member = crate::ActorId> {
    membership: Member,
    inner: Rc<Inner<S>>,
    result: OwnerResult,
    role: PhantomData<fn() -> (Role, Clock)>,
}

#[cfg(any(
    all(any(feature = "tokio", feature = "bevy"), not(target_family = "wasm")),
    aktor_browser_local
))]
pub(crate) struct WeakHandle<S, Role = (), Clock = (), Member = crate::ActorId> {
    membership: Member,
    inner: Weak<Inner<S>>,
    result: Weak<Published>,
    role: PhantomData<fn() -> (Role, Clock)>,
}

pub(crate) struct Owner<S> {
    pub hooks: hooks::CallHooks<S>,
    #[cfg(aktor_browser_local)]
    pub page: bool,
    inner: Rc<OwnerState<S>>,
}

pub(crate) struct Completion {
    inner: Rc<Completed>,
    result: OwnerResult,
}

#[must_use = "await the request, or explicitly send or cast it"]
pub struct Request<'a, S, O, Role = (), Clock = ()> {
    inner: &'a Inner<S>,
    role: PhantomData<fn() -> Role>,
    operation: Operation,
    call: Option<Box<dyn request::Prepared<S, O>>>,
    reply: Option<Reply<O, Clock>>,
    space: Option<event::Listener<'a>>,
    submitted: bool,
    dead: Dead,
}

#[must_use = "await the reply to receive the operation's result"]
pub struct Reply<O, Clock = ()> {
    clock: PhantomData<fn() -> Clock>,
    answer: Rc<Answer<O>>,
    dead: Dead,
}

// Detecting unanswered calls inside a runner needs `turn`, which needs std.
#[cfg(feature = "std")]
type Dead = crate::turn::DeadCall;
#[cfg(not(feature = "std"))]
#[derive(Default)]
struct Dead;

pub(crate) type Channel<S, Clock = ()> = (Handle<S, (), Clock, ()>, Owner<S>);

#[derive(Er)]
pub(crate) enum OwnerError<E = ()> {
    Setup(#[er(fmt_skip)] E),
    SetupDiagnostic { id: crate::FailureId },
    SetupPanic,
    Cleanup(#[er(fmt_skip)] E),
    CleanupFailure { id: Option<crate::FailureId> },
    Runner,
    Cancelled,
}

type OwnerFailure = crate::report::Stored<OwnerError>;
type Observed<E> = (Rc<OwnerError<E>>, OwnerFailure);

#[derive(Er)]
pub(crate) struct SharedOwnerError {
    #[er(source)]
    pub cause: Rc<OwnerError>,
    pub later: alloc::vec::Vec<Rc<OwnerError>>,
}

struct Published {
    outcome: RefCell<Option<Result<(), Observed<()>>>>,
    later: RefCell<alloc::vec::Vec<Rc<OwnerError>>>,
}

type OwnerResult = Rc<Published>;

struct OwnerState<S> {
    mailbox: Rc<Inner<S>>,
    result: OwnerResult,
}
impl<S> core::ops::Deref for OwnerState<S> {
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
    cancelled: Cell<bool>,
    handles: Cell<usize>,
    capacity: usize,
    jobs: Rc<jobs::Jobs>,
    owner_waker: RefCell<Option<Waker>>,
    space: Event,
}

#[cfg(feature = "std")]
struct Entered<'a, S> {
    inner: &'a Inner<S>,
    previous: Option<Rc<jobs::Jobs>>,
}

struct Completed {
    #[cfg(aktor_host_producer)]
    producer: core::num::NonZeroU128,
    group: RefCell<Option<(Rc<str>, crate::AktorExecution, StopSignal)>>,
    lost: Cell<bool>,
    init: Cell<crate::InitState>,
    cleanup_completed: Cell<bool>,
    ready: RefCell<Option<Result<(), Observed<()>>>>,
    diagnostics: Rc<RefCell<alloc::vec::Vec<OwnerFailure>>>,
    cut_call: Cell<bool>,
    ran_out: Cell<bool>,
    changed: Event,
}

struct CompletionGuard<'a, S, E> {
    inner: &'a OwnerState<S>,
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
    Ready(O),
    Lost,
    Taken,
    Abandoned,
}

impl<S, Role, Clock, Member> Handle<S, Role, Clock, Member> {
    fn with_membership<T>(&self, membership: T) -> Handle<S, Role, Clock, T> {
        self.inner.handles.set(self.inner.handles.get() + 1);

        Handle {
            inner: self.inner.clone(),
            result: self.result.clone(),
            membership,
            role: PhantomData,
        }
    }
}
