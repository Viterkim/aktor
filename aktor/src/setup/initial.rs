#[cfg(any(aktor_dedicated, feature = "bevy"))]
use super::arguments::CallStart;
use super::arguments::LocalStart;
use crate::AktorStartReason;
use alloc::string::String;
use core::convert::Infallible;
use er::*;

#[cfg(all(
    any(feature = "tokio", feature = "std_thread"),
    not(target_family = "wasm")
))]
mod native;
#[cfg(all(
    any(feature = "tokio", feature = "std_thread"),
    not(target_family = "wasm")
))]
pub use native::opened;

/// Select an infallible or fallible initializer on an actor setup.
pub struct AktorStart<F, Args = ()>(pub(crate) F, core::marker::PhantomData<fn(Args)>);

#[cfg(all(
    any(feature = "tokio", feature = "std_thread"),
    not(target_family = "wasm")
))]
pub struct OpenedInit<F, Args>(pub(super) F, core::marker::PhantomData<fn(Args)>);

pub struct ReadyInit<F>(pub F);

type ReadyResult<S> = Result<S, (Infallible, String)>;

#[allow(non_snake_case)]
impl<F> AktorStart<F> {
    /// Open the actor state and move its other value back to the startup caller.
    #[cfg(all(
        any(feature = "tokio", feature = "std_thread"),
        not(target_family = "wasm")
    ))]
    pub fn Opened<Args, S, R, Fut>(
        start: F,
    ) -> OpenedInit<impl FnOnce(Args) -> ReadyState<Fut>, Args>
    where
        F: CallStart<Args, Future = Fut>,
        Fut: Future<Output = (S, R)>,
    {
        OpenedInit(
            move |args| ReadyState {
                future: start.call(args),
            },
            core::marker::PhantomData,
        )
    }

    #[cfg(all(
        any(feature = "tokio", feature = "std_thread"),
        not(target_family = "wasm")
    ))]
    pub fn TryOpened<Args, S, R, X, Fut>(start: F) -> OpenedInit<impl FnOnce(Args) -> Fut, Args>
    where
        F: CallStart<Args, Future = Fut>,
        Fut: Future<Output = Result<(S, R), X>>,
    {
        OpenedInit(move |args| start.call(args), core::marker::PhantomData)
    }

    pub fn Try<Args>(start: F) -> AktorStart<F, Args>
    where
        F: LocalStart<Args>,
    {
        AktorStart(start, core::marker::PhantomData)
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
    type Output = ReadyResult<F::Output>;

    async fn local_call(self, args: Args) -> Self::Output {
        Ok(self.0.local_call(args).await)
    }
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
    type Output = Result<F::Output, (Infallible, String)>;

    fn poll(
        self: core::pin::Pin<&mut Self>,
        cx: &mut core::task::Context<'_>,
    ) -> core::task::Poll<Self::Output> {
        self.project().future.poll(cx).map(Ok)
    }
}

/// Which actor in a setup tuple returned its initializer error, in the same order as the handles.
#[derive(Debug)]
pub enum AktorBranch<
    A,
    B,
    C = Infallible,
    D = Infallible,
    E = Infallible,
    F = Infallible,
    G = Infallible,
    H = Infallible,
> {
    First(A),
    Second(B),
    Third(C),
    Fourth(D),
    Fifth(E),
    Sixth(F),
    Seventh(G),
    Eighth(H),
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
    /// The initializer error moves to the caller that owns this start.
    #[er(fmt_skip)]
    pub(crate) init: Option<E>,
    pub(crate) reason: AktorStartReason,
    #[er(fmt_skip)]
    pub(crate) failure_id: Option<crate::FailureId>,
}

pub type StartFailure<E = core::convert::Infallible> = ErTree<LaunchError<E>>;
