use super::AktorEndFuture;
use crate::{AktorCleanupFailure, AktorJobOutput};
use alloc::boxed::Box;
use alloc::string::String;
use core::{future::Future, marker::PhantomData};

pub struct AktorNoCleanup;
pub struct AktorCleanupCallback<Form>(PhantomData<Form>);
pub struct AktorCleanupSync<Form>(PhantomData<Form>);

fn cleanup<E: 'static>(result: Result<(), (E, String)>) -> Result<(), AktorCleanupFailure> {
    let Err((data, report)) = result else {
        return Ok(());
    };

    #[cfg(not(any(aktor_dedicated, feature = "bevy")))]
    drop(data);

    Err(AktorCleanupFailure {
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
        dropped: crate::panic::drop_error(data),
    })
}

pub trait AktorEndCall<S, Mode> {
    type Error;
    fn run_typed(self, state: S) -> impl Future<Output = Result<(), (Self::Error, String)>>;

    fn run(self, state: S) -> impl Future<Output = Result<(), AktorCleanupFailure>>
    where
        Self: Sized,
        Self::Error: 'static,
    {
        async move { cleanup(self.run_typed(state).await) }
    }
}
impl<S> AktorEndCall<S, AktorNoCleanup> for () {
    type Error = core::convert::Infallible;

    async fn run_typed(self, state: S) -> Result<(), (Self::Error, String)> {
        drop(state);
        Ok(())
    }
}
impl<S, F, O, Form> AktorEndCall<S, AktorCleanupCallback<Form>> for F
where
    F: AsyncFnOnce(S) -> O,
    O: AktorJobOutput<Form, Value = ()>,
{
    type Error = O::Error;

    async fn run_typed(self, state: S) -> Result<(), (Self::Error, String)> {
        self(state).await.into_job()
    }
}
impl<S, F, O, Form> AktorEndCall<S, AktorCleanupSync<Form>> for F
where
    F: FnOnce(S) -> O,
    O: AktorJobOutput<Form, Value = ()>,
{
    type Error = O::Error;

    async fn run_typed(self, state: S) -> Result<(), (Self::Error, String)> {
        self(state).into_job()
    }
}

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
impl<S: Send + 'static, F, Fut, O, Form> AktorSendEnd<S, AktorCleanupCallback<Form>> for F
where
    F: FnOnce(S) -> Fut + Send + 'static,
    Fut: Future<Output = O> + Send + 'static,
    O: AktorJobOutput<Form, Value = ()> + 'static,
    O::Error: 'static,
{
    fn finish(self, state: S) -> AktorEndFuture {
        let future = self(state);

        Box::pin(async move { cleanup(future.await.into_job()) })
    }
}
impl<S: Send + 'static, F, O, Form> AktorSendEnd<S, AktorCleanupSync<Form>> for F
where
    F: FnOnce(S) -> O + Send + 'static,
    O: AktorJobOutput<Form, Value = ()> + 'static,
    O::Error: 'static,
{
    fn finish(self, state: S) -> AktorEndFuture {
        Box::pin(async move { cleanup(self(state).into_job()) })
    }
}
