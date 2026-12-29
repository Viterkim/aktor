mod impls;

#[cfg(aktor_task)]
use super::CallStart;
use super::{AktorStart, InitShape, LocalStart, OpenedInit};
use crate::{
    AktorConfigured, AktorExecution, AktorFailureInput, AktorFailureSource, AktorOpened,
    AktorPhase, AktorSetupError, AktorStartReason,
    lock::{self, Lock},
    setup::{
        AktorMode, StartAnswer, drop_error,
        group::{AktorLaunch, AktorSetupGroup, Launch},
    },
    start_context::{AktorStartContext, GroupCreation},
};
use core::{
    future::Future,
    marker::PhantomData,
    pin::Pin,
    task::{Context, Poll, ready},
};
use er::*;
use portable_atomic_util::Arc;

pub trait OpenedTypes<Args> {
    type State;
    type Ready;
}

pub struct Opening<F, G: AktorSetupGroup, R> {
    start: F,
    unread: Arc<Unread<G, R>>,
}

pub struct Unread<G: AktorSetupGroup, R> {
    value: Lock<Option<R>>,
    kill: G::AktorKillSwitch,
    source: AktorFailureSource<()>,
}

pub struct Opened<Started, G: AktorSetupGroup, R> {
    started: Started,
    unread: Arc<Unread<G, R>>,
}

#[cfg(aktor_task)]
pin_project_lite::pin_project! {
    pub struct OpeningState<F, G: AktorSetupGroup, R> {
        #[pin]
        future: F,
        unread: Arc<Unread<G, R>>,
    }
}

type Plain<S, Init, Args, G, Kind, End, Signature> = AktorConfigured<
    S,
    AktorStart<Opening<Init, G, <Init as OpenedTypes<Args>>::Ready>, Args>,
    Kind,
    End,
    Signature,
>;
