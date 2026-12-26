pub mod clock;
pub(crate) mod hooks;
#[cfg(feature = "std")]
pub(crate) mod panic;

mod calls;
mod dispatch;
pub(crate) mod event;
mod group;
mod impls;
pub(crate) mod interval;
mod jobs;
mod latest;
pub use jobs::AktorLocalJobReceipt;
#[cfg(aktor_browser_local)]
pub(crate) use jobs::JobFrom;
mod request;
mod signal;
#[cfg(not(feature = "std"))]
mod turn;

pub type AktorMainStarting<Clock> = crate::setup::AktorMainStarting<AktorGroup<Clock>>;

pub(crate) type LocalReady = LocalFuture<'static, crate::setup::StartAnswer>;

pub(crate) use calls::Calls;
pub use group::AktorGroup;
pub(crate) use group::AktorKillSwitch;
pub(crate) use hooks::Job;
pub(crate) use impls::channel;
#[cfg(all(test, feature = "std", aktor_cross_core))]
pub(crate) use impls::channel_with_inbox;
#[cfg(aktor_cross_core)]
pub(crate) use impls::cross_core_channel;
#[cfg(any(aktor_task, aktor_browser_local))]
pub(crate) use impls::runner::Running;
pub use impls::runner::serve;
pub use impls::runner::{AktorCustomCall, AktorInbox};
pub(crate) use impls::runner::{RunnerStep, Steps, every_call, runner};
pub use latest::AktorLocalLatestResults;
#[doc(hidden)]
pub use latest::AktorLocalLatestSender;

use crate::{
    Cut,
    latest::slot::Sessions,
    message::{
        LocalFuture,
        body::{Answers, Around, Run},
    },
    operation::AktorOperation,
    waker::{Payload, Theirs},
};
use alloc::{
    boxed::Box,
    rc::{Rc, Weak},
    string::String,
};
use core::{
    any::Any,
    cell::{Cell, RefCell},
    future::Future,
    marker::PhantomData,
    task::Poll,
};
use er::*;
use event::Event;
pub(crate) use signal::StopSignal;

pub struct AktorLocal<S, Role = (), Member = crate::ActorId> {
    membership: Member,
    inner: Rc<Shared>,
    role: PhantomData<fn(S) -> (S, Role)>,
}

#[cfg(any(aktor_task, aktor_browser_local))]
pub(crate) struct WeakHandle<S, Role = (), Member = crate::ActorId> {
    membership: Member,
    inner: Weak<Shared>,
    role: PhantomData<fn(S) -> (S, Role)>,
}

pub(crate) struct Owner {
    pub hooks: hooks::CallHooks<dyn Any>,
    #[cfg(aktor_browser_local)]
    pub page: bool,
    inner: Rc<Shared>,
}

#[doc(hidden)]
#[must_use = "await the request or push it"]
pub struct AktorLocalRequest<'a, S, O, Role = ()> {
    // Drop the reply first, otherwise the call that leaves the line wakes the caller who's just dropping this.
    reply: AktorLocalReply<O>,
    call: Asking<'a>,
    role: PhantomData<fn(S) -> (S, Role)>,
}

struct Asking<'a> {
    inner: &'a Shared,
    message: Option<Message>,
    place: Option<u64>,
}

#[must_use = "await the reply to receive the operation's result"]
pub struct AktorLocalReply<O> {
    answer: Rc<Call<O, dyn Any>>,
    dead: Dead,
}

#[derive(Default)]
pub(crate) struct EndWait {
    began: Cell<bool>,
    #[cfg(feature = "std")]
    operation: Cell<Option<AktorOperation>>,
}

#[cfg(feature = "std")]
pub(crate) type Dead = crate::turn::DeadCall;
#[cfg(not(feature = "std"))]
#[derive(Default)]
pub(crate) struct Dead;

pub(crate) type Channel = (AktorLocal<(), (), ()>, Owner);

#[derive(Clone, Copy, Er)]
pub(crate) enum OwnerError {
    SetupDiagnostic {
        id: crate::FailureId,
    },
    #[cfg(feature = "std")]
    SetupPanic,
    Cleanup,
    CleanupFailure {
        id: crate::FailureId,
    },
    Runner,
    Cancelled,
}

pub(crate) type OwnerFailure = crate::report::Stored<OwnerError>;
pub(crate) type Observed = (OwnerError, OwnerFailure);

// Keep the state's type out of here, code that knows it gets compiled again for every actor.
pub(crate) struct Shared {
    #[cfg(aktor_cross_core)]
    cross_core: Option<crate::cross_core::Inbox>,
    queue: RefCell<Calls<Message>>,
    jobs: RefCell<alloc::vec::Vec<jobs::Work>>,
    jobs_over: Cell<bool>,
    completion: Rc<Completion>,
    closed: Event,
    #[cfg(any(aktor_task, aktor_browser_local))]
    piled_up: Cell<bool>,
    polling: Cell<bool>,
    #[cfg(not(feature = "std"))]
    open: Cell<bool>,
    #[cfg(feature = "std")]
    pub stop: alloc::sync::Arc<crate::stopping::LocalStop>,
    sessions: Sessions,
    cut: Cell<Option<Cut>>,
    handles: Cell<usize>,
    owner_waker: Cell<Option<Rc<Theirs>>>,
}

// Counts as a handle, so the queue stays open after the user dropped their last one.
pub(crate) struct Keep(Rc<Shared>);

#[cfg(feature = "std")]
struct Entered<'a> {
    shared: &'a Shared,
    previous: Option<Rc<Shared>>,
}

pub(crate) struct Completion {
    producer: core::num::NonZeroU128,
    group: RefCell<Option<(Rc<str>, crate::AktorExecution, StopSignal)>>,
    #[cfg(aktor_shared_group)]
    runner: Cell<bool>,
    lost: Cell<bool>,
    stopped: Cell<bool>,
    init: Cell<crate::InitState>,
    exit: Cell<crate::OwnerExit>,
    ready: Cell<Option<bool>>,
    result: core::cell::OnceCell<Result<(), Observed>>,
    diagnostics: RefCell<alloc::vec::Vec<OwnerFailure>>,
    cut_call: Cell<bool>,
    ran_out: Cell<bool>,
    changed: Event,
}

struct CompletionGuard<'a> {
    inner: &'a Shared,
    failure: Option<Observed>,
    armed: bool,
}

struct Message {
    operation: AktorOperation,
    job: Rc<dyn Job>,
}

impl Drop for Message {
    fn drop(&mut self) {
        self.job.close();
    }
}

struct Call<O, Work: ?Sized> {
    completion: Rc<Completion>,
    result: RefCell<AnswerState<O>>,
    work: Work,
}

pub(crate) struct Pending<I, O> {
    pub call: Cell<Option<I>>,
    pub run: Run<I, O>,
}

enum AnswerState<O> {
    Waiting(Theirs),
    Ready(O),
    Lost,
    Taken,
    Abandoned,
}

impl<S, Role, Member> AktorLocal<S, Role, Member> {
    pub(crate) fn with_membership<T, NewRole, M>(
        &self,
        membership: M,
    ) -> AktorLocal<T, NewRole, M> {
        self.inner.hold();

        AktorLocal {
            inner: self.inner.clone(),
            membership,
            role: PhantomData,
        }
    }
}
