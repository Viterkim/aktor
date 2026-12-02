use super::AktorEndFuture;
use crate::AktorCleanupFailure;
use alloc::boxed::Box;
use alloc::string::String;
use core::{future::Future, marker::PhantomData};

// Marker types so AktorNew infers the cleanup signature from `end`.
pub struct AktorNoCleanup;
pub struct AktorCleanupCallback<E>(PhantomData<E>);
pub struct AktorCleanupCallbackUnit;
pub struct AktorCleanupSync<E>(PhantomData<E>);
pub struct AktorCleanupSyncUnit;

fn failed<E: Send + Sync + 'static, X: Into<(E, String)>>(error: X) -> AktorCleanupFailure {
    let (data, report) = error.into();
    #[cfg(not(any(aktor_dedicated, feature = "bevy")))]
    drop(data);

    AktorCleanupFailure {
        #[cfg(any(
            aktor_dedicated,
            feature = "bevy",
            all(
                feature = "wasm_threads",
                target_family = "wasm",
                target_feature = "atomics"
            )
        ))]
        report,
        #[cfg(not(any(
            aktor_dedicated,
            feature = "bevy",
            all(
                feature = "wasm_threads",
                target_family = "wasm",
                target_feature = "atomics"
            )
        )))]
        _report: report,
        #[cfg(any(aktor_dedicated, feature = "bevy"))]
        drop_panic: crate::panic::drop_error(data),
    }
}

/// Runs end and preserves its typed error for the owner.
pub trait AktorEndCall<S, Mode> {
    type Error;
    fn run_typed(self, state: S) -> impl Future<Output = Result<(), (Self::Error, String)>>;

    fn run(self, state: S) -> impl Future<Output = Result<(), AktorCleanupFailure>>
    where
        Self: Sized,
        Self::Error: Send + Sync + 'static,
    {
        async move {
            match self.run_typed(state).await {
                Ok(()) => Ok(()),
                Err(error) => Err(failed(error)),
            }
        }
    }
}
impl<S> AktorEndCall<S, AktorNoCleanup> for () {
    type Error = core::convert::Infallible;

    async fn run_typed(self, state: S) -> Result<(), (Self::Error, String)> {
        drop(state);
        Ok(())
    }
}
impl<S, F, X, E> AktorEndCall<S, AktorCleanupCallback<E>> for F
where
    F: AsyncFnOnce(S) -> Result<(), X>,
    X: Into<(E, String)>,
{
    type Error = E;

    async fn run_typed(self, state: S) -> Result<(), (Self::Error, String)> {
        match self(state).await {
            Ok(()) => Ok(()),
            Err(error) => Err(error.into()),
        }
    }
}
impl<S, F> AktorEndCall<S, AktorCleanupCallbackUnit> for F
where
    F: AsyncFnOnce(S),
{
    type Error = core::convert::Infallible;

    async fn run_typed(self, state: S) -> Result<(), (Self::Error, String)> {
        self(state).await;
        Ok(())
    }
}

impl<S, F, X, E> AktorEndCall<S, AktorCleanupSync<E>> for F
where
    F: FnOnce(S) -> Result<(), X>,
    X: Into<(E, String)>,
{
    type Error = E;

    async fn run_typed(self, state: S) -> Result<(), (Self::Error, String)> {
        match self(state) {
            Ok(()) => Ok(()),
            Err(error) => Err(error.into()),
        }
    }
}
impl<S, F> AktorEndCall<S, AktorCleanupSyncUnit> for F
where
    F: FnOnce(S),
{
    type Error = core::convert::Infallible;

    async fn run_typed(self, state: S) -> Result<(), (Self::Error, String)> {
        self(state);
        Ok(())
    }
}

/// Runs end on an executor that can move the future between threads.
pub trait AktorSendEnd<S, Mode>: Send + 'static {
    fn finish(self, state: S) -> AktorEndFuture;
}
impl<S: Send + 'static> AktorSendEnd<S, AktorNoCleanup> for () {
    fn finish(self, state: S) -> AktorEndFuture {
        Box::pin(async move {
            drop(state);
            Ok(())
        })
    }
}
impl<S: Send + 'static, F, Fut, X, E> AktorSendEnd<S, AktorCleanupCallback<E>> for F
where
    F: FnOnce(S) -> Fut + Send + 'static,
    Fut: Future<Output = Result<(), X>> + Send + 'static,
    X: Into<(E, String)> + 'static,
    E: Send + Sync + 'static,
{
    fn finish(self, state: S) -> AktorEndFuture {
        let future = self(state);

        Box::pin(async move {
            match future.await {
                Ok(()) => Ok(()),
                Err(error) => Err(failed(error)),
            }
        })
    }
}
impl<S: Send + 'static, F, Fut> AktorSendEnd<S, AktorCleanupCallbackUnit> for F
where
    F: FnOnce(S) -> Fut + Send + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    fn finish(self, state: S) -> AktorEndFuture {
        let future = self(state);

        Box::pin(async move {
            future.await;
            Ok(())
        })
    }
}

impl<S: Send + 'static, F, X, E> AktorSendEnd<S, AktorCleanupSync<E>> for F
where
    F: FnOnce(S) -> Result<(), X> + Send + 'static,
    X: Into<(E, String)> + 'static,
    E: Send + Sync + 'static,
{
    fn finish(self, state: S) -> AktorEndFuture {
        Box::pin(async move {
            match self(state) {
                Ok(()) => Ok(()),
                Err(error) => Err(failed(error)),
            }
        })
    }
}
impl<S: Send + 'static, F> AktorSendEnd<S, AktorCleanupSyncUnit> for F
where
    F: FnOnce(S) + Send + 'static,
{
    fn finish(self, state: S) -> AktorEndFuture {
        Box::pin(async move {
            self(state);
            Ok(())
        })
    }
}
