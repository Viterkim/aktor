#[cfg(aktor_task)]
use super::arguments::CallStart;
use super::arguments::LocalStart;
use crate::{AktorJobOutput, AktorOpened, AktorStartReason};
use alloc::{boxed::Box, string::String};
use core::{any::Any, convert::Infallible};
use er::*;

mod opened;

pub struct AktorStart<F, Args = ()>(pub(crate) F, core::marker::PhantomData<fn(Args)>);

#[derive(Debug)]
pub struct OpenedInit<F, Args>(pub F, core::marker::PhantomData<fn(Args)>);

#[derive(Debug)]
pub struct ReadyInit<F>(pub F);

#[derive(Debug)]
pub struct TryInit<F>(pub F);

pub trait AktorStartShape<E> {
    type Form;
    type Started<T: StartedActor>: AktorJobOutput<Self::Form, Value = T, Err = E>;

    fn started<T: StartedActor>(result: Result<T, (E, String)>) -> Self::Started<T>;
}

pub trait StartedActor: AktorJobOutput<(), Value = Self, Err = Infallible> + Sized {}
impl<T: AktorJobOutput<(), Value = T, Err = Infallible>> StartedActor for T {}

#[derive(Debug)]
pub struct CannotFail;

#[derive(Debug)]
pub struct CanFail;

pub trait InitShape<E> {
    type Shape: AktorStartShape<E>;
}

#[allow(non_snake_case)]
impl<F> AktorStart<F> {
    /// Return [`AktorOpened`] to send a value back to whoever started the actor.
    pub fn Opened<Args, S, R>(start: F) -> OpenedInit<ReadyInit<F>, Args>
    where
        F: LocalStart<Args, Output = AktorOpened<S, R>>,
    {
        OpenedInit(ReadyInit(start), core::marker::PhantomData)
    }

    pub fn TryOpened<Args, S, R, X>(start: F) -> OpenedInit<TryInit<F>, Args>
    where
        F: LocalStart<Args, Output = Result<AktorOpened<S, R>, X>>,
    {
        OpenedInit(TryInit(start), core::marker::PhantomData)
    }

    pub fn Try<Args>(start: F) -> AktorStart<TryInit<F>, Args>
    where
        F: LocalStart<Args>,
    {
        AktorStart(TryInit(start), core::marker::PhantomData)
    }

    pub fn Ready<Args>(start: F) -> AktorStart<ReadyInit<F>, Args>
    where
        F: LocalStart<Args>,
    {
        AktorStart(ReadyInit(start), core::marker::PhantomData)
    }
}

#[cfg(aktor_task)]
impl<F: CallStart<Args>, Args> CallStart<Args> for ReadyInit<F> {
    type Future = ReadyState<F::Future>;

    fn call(self, args: Args) -> Self::Future {
        ReadyState {
            future: self.0.call(args),
        }
    }
}

impl<F: LocalStart<Args>, Args> LocalStart<Args> for ReadyInit<F> {
    type Output = Result<F::Output, Infallible>;

    async fn local_call(self, args: Args) -> Self::Output {
        Ok(self.0.local_call(args).await)
    }
}

#[cfg(aktor_task)]
impl<F: CallStart<Args>, Args> CallStart<Args> for TryInit<F> {
    type Future = F::Future;

    fn call(self, args: Args) -> Self::Future {
        self.0.call(args)
    }
}

impl<F: LocalStart<Args>, Args> LocalStart<Args> for TryInit<F> {
    type Output = F::Output;

    fn local_call(self, args: Args) -> impl core::future::Future<Output = Self::Output> {
        self.0.local_call(args)
    }
}

impl AktorStartShape<Infallible> for CannotFail {
    type Form = ();
    type Started<T: StartedActor> = T;

    fn started<T: StartedActor>(result: Result<T, (Infallible, String)>) -> T {
        match result {
            Ok(value) => value,
            Err((never, _)) => match never {},
        }
    }
}

impl<E> AktorStartShape<E> for CanFail {
    type Form = (E,);
    type Started<T: StartedActor> = Result<T, (E, String)>;

    fn started<T: StartedActor>(result: Result<T, (E, String)>) -> Self::Started<T> {
        result
    }
}

impl<F> InitShape<Infallible> for ReadyInit<F> {
    type Shape = CannotFail;
}

impl<F, E> InitShape<E> for TryInit<F> {
    type Shape = CanFail;
}

#[cfg(aktor_task)]
pin_project_lite::pin_project! {
    #[derive(Debug)]
    pub struct ReadyState<F> {
        #[pin]
        future: F,
    }
}

#[cfg(aktor_task)]
impl<F: core::future::Future> core::future::Future for ReadyState<F> {
    type Output = Result<F::Output, Infallible>;

    fn poll(
        self: core::pin::Pin<&mut Self>,
        cx: &mut core::task::Context<'_>,
    ) -> core::task::Poll<Self::Output> {
        self.project().future.poll(cx).map(Ok)
    }
}

impl<E> LaunchError<E> {
    #[cfg(feature = "local")]
    #[track_caller]
    pub(crate) fn init((data, report): (E, String)) -> StartFailure<E>
    where
        E: 'static,
    {
        let error = Self {
            reason: AktorStartReason::Init,
            failure_id: None,
            init: Some(data),
        };

        error.er_save("what your `start` returned", report)
    }
}

#[cfg(any(aktor_threads, aktor_task))]
impl LaunchError<Box<dyn Any + Send>> {
    pub fn arrived(failure: StartFailure<Box<dyn Any + Send>>) -> StartFailure<Box<dyn Any>> {
        ErTree {
            top: LaunchError {
                reason: failure.top.reason,
                failure_id: failure.top.failure_id,
                init: failure.top.init.map(|error| error as Box<dyn Any>),
            },
            sub: failure.sub,
            src_location: failure.src_location,
        }
    }
}

impl crate::AktorGroupError {
    pub(crate) fn start_reason(&self) -> AktorStartReason {
        match self {
            Self::Stopping | Self::Stopped => AktorStartReason::Stopping,
            Self::NotStarted => AktorStartReason::NotStarted,
            Self::ShutdownTaken => AktorStartReason::DriverFailed,
            Self::ListenerTaken => AktorStartReason::DriverFailed,
            Self::NoDefaultRuntime => AktorStartReason::NoRuntime,
        }
    }
}

#[derive(Er)]
pub struct LaunchError<E = core::convert::Infallible> {
    pub(crate) reason: AktorStartReason,
    #[er(fmt_skip, default)]
    pub(crate) failure_id: Option<crate::FailureId>,
    #[er(fmt_skip, default)]
    pub(crate) init: Option<E>,
}

pub type StartFailure<E = core::convert::Infallible> = ErTree<LaunchError<E>>;

pub type StartAnswer<T = ()> = Result<T, StartFailure<Box<dyn Any>>>;

shows! {
    [F, Args] AktorStart<F, Args>;
}
