#[cfg(aktor_task)]
use super::AktorEndFuture;
#[cfg(any(aktor_threads, feature = "bevy", feature = "local"))]
use crate::AktorCleanupFailure;
use crate::AktorJobOutput;
use crate::setup::run_cleanup;
#[cfg(aktor_task)]
use alloc::boxed::Box;
use alloc::string::String;
use core::{future::Future, marker::PhantomData};

#[derive(Debug)]
pub struct AktorNoCleanup;
#[derive(Debug)]
pub struct AktorCleanupCallback<Form>(PhantomData<Form>);
#[derive(Debug)]
pub struct AktorCleanupSync<Form>(PhantomData<Form>);

#[cfg(any(aktor_threads, feature = "bevy", feature = "local"))]
pub fn cleanup<E>(result: Result<(), (E, String)>) -> Result<(), AktorCleanupFailure> {
    let Err((data, report)) = result else {
        return Ok(());
    };

    #[cfg(not(feature = "std"))]
    drop(data);

    Err(AktorCleanupFailure {
        report,
        #[cfg(feature = "std")]
        dropped: crate::panic::drop_error(data),
    })
}

pub trait AktorEndCall<S, Mode> {
    type Err;
    fn run_typed(self, state: S) -> impl Future<Output = Result<(), (Self::Err, String)>>;

    #[cfg(any(aktor_threads, feature = "bevy", feature = "local"))]
    fn run(self, state: S) -> impl Future<Output = Result<(), AktorCleanupFailure>>
    where
        Self: Sized,
        Self::Err: 'static,
    {
        async move { cleanup(self.run_typed(state).await) }
    }
}
impl<S> AktorEndCall<S, AktorNoCleanup> for () {
    type Err = core::convert::Infallible;

    async fn run_typed(self, state: S) -> Result<(), (Self::Err, String)> {
        drop(state);
        Ok(())
    }
}
impl<S, F, O, Form> AktorEndCall<S, AktorCleanupCallback<Form>> for F
where
    F: AsyncFnOnce(S) -> O,
    O: AktorJobOutput<Form, Value = ()>,
{
    type Err = O::Err;

    async fn run_typed(self, state: S) -> Result<(), (Self::Err, String)> {
        run_cleanup(self(state)).await.into_job()
    }
}
impl<S, F, O, Form> AktorEndCall<S, AktorCleanupSync<Form>> for F
where
    F: FnOnce(S) -> O,
    O: AktorJobOutput<Form, Value = ()>,
{
    type Err = O::Err;

    async fn run_typed(self, state: S) -> Result<(), (Self::Err, String)> {
        self(state).into_job()
    }
}

#[cfg(aktor_task)]
pub trait AktorSendEnd<S, Mode>: Send + 'static {
    fn finish(self, state: S) -> AktorEndFuture;
}
#[cfg(aktor_task)]
impl<S: Send + 'static> AktorSendEnd<S, AktorNoCleanup> for () {
    fn finish(self, state: S) -> AktorEndFuture {
        Box::pin(async move {
            drop(state);
            Ok(())
        })
    }
}
#[cfg(aktor_task)]
impl<S: Send + 'static, F, Fut, O, Form> AktorSendEnd<S, AktorCleanupCallback<Form>> for F
where
    F: FnOnce(S) -> Fut + Send + 'static,
    Fut: Future<Output = O> + Send + 'static,
    O: AktorJobOutput<Form, Value = ()> + 'static,
    O::Err: 'static,
{
    fn finish(self, state: S) -> AktorEndFuture {
        let future = self(state);

        Box::pin(async move { cleanup(run_cleanup(future).await.into_job()) })
    }
}
#[cfg(aktor_task)]
impl<S: Send + 'static, F, O, Form> AktorSendEnd<S, AktorCleanupSync<Form>> for F
where
    F: FnOnce(S) -> O + Send + 'static,
    O: AktorJobOutput<Form, Value = ()> + 'static,
    O::Err: 'static,
{
    fn finish(self, state: S) -> AktorEndFuture {
        Box::pin(async move { cleanup(self(state).into_job()) })
    }
}
