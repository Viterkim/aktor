use crate::{
    AktorCleanupFailure, AktorExecution, AktorKillSwitch, AktorStuck, Cut, OwnerOutcome,
    group::watch,
    operation::{AktorOperation, hooks::CallHooks},
    owner_tasks::JobOwner,
    queue::{HandleInner, Mailbox, mailbox::Queued},
    setup::StartFailure,
};
use alloc::{boxed::Box, string::String, vec::Vec};
use core::{any::Any, future::Future, time::Duration};
use er::*;
use futures_util::task::AtomicWaker;
use std::sync::{Arc, Weak, atomic::AtomicBool};
use tokio::sync::oneshot;

pub mod clock;
mod impls;
mod intervals;
mod register;
mod run;

pub use clock::Clock;
pub use impls::hooks;
#[cfg(aktor_browser_threads)]
pub(crate) use register::Control;
#[cfg(aktor_task)]
pub use register::{Join, TaskJoin};
pub(crate) use register::{Registered, register};
pub(crate) use run::serve;

pub trait Mail: Sized {
    type State;

    fn operation(&self) -> AktorOperation;
    fn any(state: &mut Self::State) -> &mut dyn Any;

    fn run<'a>(
        &'a mut self,
        state: &'a mut Self::State,
        hooks: &'a mut CallHooks<dyn Any>,
    ) -> impl Future<Output = ()> + 'a;

    /// Unlike a drop this lets a panic out, so whoever calls it has to catch that.
    fn discard(self);

    /// Always just `queued.withdraw()`. Called directly it gets compiled again in every crate that calls an actor.
    fn leaves(queued: &Queued<Self>);

    /// Only good for `discard`. When the thread traps, the page has nothing else of the call.
    #[cfg(aktor_browser_threads)]
    fn twin(&self) -> Self;
}

pub(crate) struct Serve<M, Start, End> {
    pub mailbox: Mailbox<M>,
    pub handle: Weak<HandleInner<M>>,
    pub job_owner: Arc<JobOwner>,
    pub force: watch::Receiver<Option<Cut>>,
    pub start: Start,
    pub end: End,
    pub hooks: CallHooks<dyn Any>,
    pub intervals: Vec<Interval<M>>,
    pub stuck: AktorStuck,
    pub clock: Clock,
    pub ready: Box<dyn FnOnce(Started) + Send>,
    pub report: Report,
}

pub type InitError = Box<dyn Any + Send>;
pub type Init<S> = Result<S, (InitError, String)>;

pub(crate) enum Started {
    Ready,
    Init(StartFailure<InitError>),
    Cut,
}

pub(crate) struct Served {
    #[cfg(aktor_task)]
    pub owner_lost: bool,
    pub outcome: OwnerOutcome,
}

pub struct Interval<M> {
    pub every: Duration,
    pub message: Box<dyn FnMut(Due) -> M + Send>,
}

pub struct Due(Arc<DueState>);

#[derive(Default)]
struct DueState {
    done: AtomicBool,
    waker: AtomicWaker,
}

pub(crate) struct Report {
    admission: Arc<crate::queue::Admission>,
    served: Option<oneshot::Sender<Served>>,
    first_failure: Option<crate::Delivery>,
    owner: Arc<JobOwner>,
    outcome: OwnerOutcome,
    panic: Option<Box<dyn Any + Send>>,
    cut: bool,
    failed: bool,
}
