#[cfg(any(aktor_dedicated, feature = "bevy"))]
use super::arguments::CallStart;
use super::arguments::LocalStart;
use crate::{AktorReady, AktorStartReason};
use alloc::string::String;
use core::convert::Infallible;
use er::*;

#[cfg(aktor_dedicated)]
mod native;

pub struct AktorStart<F, Args = ()>(pub(crate) F, core::marker::PhantomData<fn(Args)>);

pub struct OpenedInit<F, Args>(pub F, core::marker::PhantomData<fn(Args)>);

pub struct ReadyInit<F>(pub F);

pub struct TryInit<F>(pub F);

/// What `app.start(..).await` gives you. A start that can't fail gives the handle, one that can gives a `Result`.
pub trait AktorStartShape<E> {
    type Started<T>;

    fn started<T>(result: Result<T, (E, String)>) -> Self::Started<T>;
}

pub struct CannotFail;

pub struct CanFail;

pub trait InitShape<E> {
    type Shape: AktorStartShape<E>;
}

#[allow(non_snake_case)]
impl<F> AktorStart<F> {
    /// Return [`AktorReady`] to send a value back to whoever started the actor.
    pub fn Opened<Args, S, R>(start: F) -> OpenedInit<ReadyInit<F>, Args>
    where
        F: LocalStart<Args, Output = AktorReady<S, R>>,
    {
        OpenedInit(ReadyInit(start), core::marker::PhantomData)
    }

    pub fn TryOpened<Args, S, R, X>(start: F) -> OpenedInit<TryInit<F>, Args>
    where
        F: LocalStart<Args, Output = Result<AktorReady<S, R>, X>>,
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

#[cfg(any(aktor_dedicated, feature = "bevy"))]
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

#[cfg(any(aktor_dedicated, feature = "bevy"))]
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
    type Started<T> = T;

    fn started<T>(result: Result<T, (Infallible, String)>) -> T {
        match result {
            Ok(value) => value,
            Err((never, _)) => match never {},
        }
    }
}

impl<E> AktorStartShape<E> for CanFail {
    type Started<T> = Result<T, (E, String)>;

    fn started<T>(result: Result<T, (E, String)>) -> Self::Started<T> {
        result
    }
}

impl<F> InitShape<Infallible> for ReadyInit<F> {
    type Shape = CannotFail;
}

impl<F, E> InitShape<E> for TryInit<F> {
    type Shape = CanFail;
}

#[cfg(any(aktor_dedicated, feature = "bevy"))]
pin_project_lite::pin_project! {
    pub struct ReadyState<F> {
        #[pin]
        future: F,
    }
}

#[cfg(any(aktor_dedicated, feature = "bevy"))]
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
    pub(crate) fn new(reason: AktorStartReason) -> Self {
        Self {
            init: None,
            reason,
            failure_id: None,
        }
    }

    #[cfg(feature = "local")]
    #[track_caller]
    pub(crate) fn init((data, report): (E, String)) -> StartFailure<E>
    where
        E: 'static,
    {
        let error = Self {
            init: Some(data),
            ..Self::new(AktorStartReason::Init)
        };

        error.er_save("report", report)
    }
}

#[cfg(any(aktor_dedicated, feature = "bevy"))]
impl<E> LaunchError<E> {
    pub fn project<T>(
        failure: StartFailure<E>,
        map: impl FnOnce(Option<E>) -> Option<T>,
    ) -> StartFailure<T> {
        ErTree {
            top: LaunchError {
                init: map(failure.top.init),
                reason: failure.top.reason,
                failure_id: failure.top.failure_id,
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
            Self::StartFailed { .. } => AktorStartReason::DriverFailed,
        }
    }
}

#[derive(Er)]
#[non_exhaustive]
pub struct LaunchError<E = core::convert::Infallible> {
    #[er(fmt_skip)]
    pub(crate) init: Option<E>,
    pub(crate) reason: AktorStartReason,
    #[er(fmt_skip)]
    pub(crate) failure_id: Option<crate::FailureId>,
}

pub type StartFailure<E = core::convert::Infallible> = ErTree<LaunchError<E>>;
