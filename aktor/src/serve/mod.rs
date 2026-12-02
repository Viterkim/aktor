//! Thread actors block on the mailbox loop on their own thread. Task actors spawn it.

use crate::{
    AktorCleanupError, AktorCleanupFailure, AktorExecution, AktorKillSwitch, AktorStuck,
    OwnerOutcome,
    operation::{Operation, hooks::CallHooks},
    queue::{HandleInner, Mailbox},
};
use alloc::{boxed::Box, string::String, vec::Vec};
use core::{any::Any, future::Future, time::Duration};
use er::*;
use futures_util::task::AtomicWaker;
use std::sync::{Arc, Weak, atomic::AtomicBool};
use tokio::sync::{mpsc, watch};

pub mod clock;
mod impls;
mod intervals;
mod register;
mod run;

pub use clock::Clock;
#[cfg(any(all(feature = "tokio", not(target_family = "wasm")), feature = "bevy"))]
pub use register::{Join, TaskJoin};
pub(crate) use register::{Registered, register};
pub(crate) use run::serve;

pub trait Mail<S>: Sized {
    type State;

    fn operation(&self) -> Operation;

    fn run<'a>(
        &'a mut self,
        state: &'a mut Self::State,
        hooks: &'a mut CallHooks<S>,
    ) -> impl Future<Output = ()> + 'a;
}

pub(crate) struct Serve<S, M, Start, End, Ready> {
    pub name: String,
    pub kind: AktorExecution,
    pub kill: AktorKillSwitch,
    pub mailbox: Mailbox<M>,
    /// Intervals post their messages through it, without keeping the actor alive.
    pub handle: Weak<HandleInner<M>>,
    pub force: watch::Receiver<bool>,
    pub start: Start,
    pub end: End,
    pub hooks: CallHooks<S>,
    pub intervals: Vec<Interval<M>>,
    pub stuck: AktorStuck,
    pub clock: Clock,
    /// Give the executor a turn every few calls, for hosts that share their threads with others.
    pub yields: bool,
    pub ready: Ready,
    /// What `end` returned, as soon as it's back.
    pub report: Report,
}

pub(crate) enum Started<E> {
    Ready,
    Init(ErTree<crate::LaunchError<E>>),
    Cut,
}

pub(crate) struct Served {
    #[cfg(any(all(feature = "tokio", not(target_family = "wasm")), feature = "bevy"))]
    pub owner_lost: bool,
    pub outcome: OwnerOutcome,
}

/// An interval turns into a message each time it's due. The message carries `Due` and drops it
/// once it ran or got thrown away, then the next wait starts.
pub struct Interval<M> {
    pub every: Duration,
    pub message: Box<dyn FnMut(Due) -> M + Send>,
}

pub struct Due(Arc<DueState>);

struct DueState {
    done: AtomicBool,
    waker: AtomicWaker,
}

/// Dropping an unfinished report tells the group the actor was cancelled.
pub(crate) struct Report {
    admission: Arc<crate::queue::Admission>,
    served: Option<mpsc::UnboundedSender<Served>>,
    first_failure: Option<crate::Delivery>,
    kill: AktorKillSwitch,
    name: String,
    kind: AktorExecution,
    outcome: OwnerOutcome,
    panic: Option<Box<dyn Any + Send>>,
    cut: bool,
    /// Something went wrong in this actor, not just somewhere in its group.
    failed: bool,
}
