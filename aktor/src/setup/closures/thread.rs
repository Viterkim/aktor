#[cfg(aktor_task)]
use super::AktorEndFuture;
#[cfg(any(aktor_threads, feature = "bevy", feature = "local"))]
use crate::AktorCleanupFailure;
use crate::AktorOutput;
use crate::setup::run_cleanup;
use crate::types::output::{ReturnedErr, returned};
#[cfg(aktor_task)]
use alloc::boxed::Box;
use core::{future::Future, marker::PhantomData};

#[derive(Debug)]
pub struct AktorNoCleanup;
#[derive(Debug)]
pub struct AktorCleanupCallback<Form>(PhantomData<Form>);
#[derive(Debug)]
pub struct AktorCleanupSync<Form>(PhantomData<Form>);

#[cfg(any(aktor_threads, feature = "bevy", feature = "local"))]
pub fn cleanup<E>(result: Result<(), ReturnedErr<E>>) -> Result<(), AktorCleanupFailure> {
    let Err(ReturnedErr {
        error: data,
        report,
        only_stops,
    }) = result
    else {
        return Ok(());
    };

    #[cfg(not(feature = "std"))]
    drop(data);

    Err(AktorCleanupFailure {
        report,
        only_stops,
        #[cfg(feature = "std")]
        dropped: crate::panic::drop_error(data),
    })
}

pub trait AktorEndCall<S, Mode> {
    type Err;
    fn run_typed(self, state: S) -> impl Future<Output = Result<(), ReturnedErr<Self::Err>>>;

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

    async fn run_typed(self, state: S) -> Result<(), ReturnedErr<Self::Err>> {
        drop(state);
        Ok(())
    }
}
impl<S, F, O, Form> AktorEndCall<S, AktorCleanupCallback<Form>> for F
where
    F: AsyncFnOnce(S) -> O,
    O: AktorOutput<Form, Value = ()>,
{
    type Err = O::Err;

    async fn run_typed(self, state: S) -> Result<(), ReturnedErr<Self::Err>> {
        returned(run_cleanup(self(state)).await)
    }
}
impl<S, F, O, Form> AktorEndCall<S, AktorCleanupSync<Form>> for F
where
    F: FnOnce(S) -> O,
    O: AktorOutput<Form, Value = ()>,
{
    type Err = O::Err;

    async fn run_typed(self, state: S) -> Result<(), ReturnedErr<Self::Err>> {
        returned(self(state))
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
    O: AktorOutput<Form, Value = ()> + 'static,
    O::Err: 'static,
{
    fn finish(self, state: S) -> AktorEndFuture {
        let future = self(state);

        Box::pin(async move { cleanup(returned(run_cleanup(future).await)) })
    }
}
#[cfg(aktor_task)]
impl<S: Send + 'static, F, O, Form> AktorSendEnd<S, AktorCleanupSync<Form>> for F
where
    F: FnOnce(S) -> O + Send + 'static,
    O: AktorOutput<Form, Value = ()> + 'static,
    O::Err: 'static,
{
    fn finish(self, state: S) -> AktorEndFuture {
        Box::pin(async move { cleanup(returned(self(state))) })
    }
}
