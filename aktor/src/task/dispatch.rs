use super::*;
use crate::call::{CastRequest, SendRequest, TimeoutRequest};
use crate::dispatch::{
    CallOutput, ReadCall, ReadOpaque, ReadState, WriteCall, WriteOpaque, WriteState,
};
use core::{ops::AsyncFnOnce, time::Duration};

impl<S: Send + 'static, Role> ReadState<S, Role> for &AktorTask<S, Role> {
    type Lease = AktorTaskState<S>;
}
impl<S: Send + 'static, Role> WriteState<S, Role> for &AktorTask<S, Role> {
    type Lease = AktorTaskState<S>;
}

impl<S: Send + 'static, I, O: 'static, Role> ReadCall<S, I, O, Role> for &AktorTask<S, Role> {
    type Request<Fut> = Prepared<S, I, Fut>;

    fn dispatch<F, Fut>(
        self,
        operation: AktorOperation,
        _: F,
        input: I,
        factory: fn(Self::Lease, I) -> Fut,
    ) -> Self::Request<Fut>
    where
        F: for<'s> AsyncFnOnce(&'s S, I) -> O + Send + 'static,
        Fut: Future<Output = (Self::Lease, O)>,
    {
        Prepared::new(self, operation, input, factory)
    }
}
impl<S: Send + 'static, I, O: 'static, Role> WriteCall<S, I, O, Role> for &AktorTask<S, Role> {
    type Request<Fut> = Prepared<S, I, Fut>;

    fn dispatch<F, Fut>(
        self,
        operation: AktorOperation,
        _: F,
        input: I,
        factory: fn(Self::Lease, I) -> Fut,
    ) -> Self::Request<Fut>
    where
        F: for<'s> AsyncFnOnce(&'s mut S, I) -> O + Send + 'static,
        Fut: Future<Output = (Self::Lease, O)>,
    {
        Prepared::new(self, operation, input, factory)
    }
}

impl<S: Send + 'static, I, Role> ReadOpaque<S, I, Role> for &AktorTask<S, Role> {
    type Output<Fut: Future>
        = Prepared<S, I, Fut>
    where
        Fut::Output: CallOutput;

    fn dispatch<F, Fut, O>(
        self,
        operation: AktorOperation,
        _: F,
        input: I,
        factory: fn(Self::Lease, I) -> Fut,
    ) -> Self::Output<Fut>
    where
        F: for<'s> AsyncFnOnce(&'s S, I) -> O + Send + 'static,
        O: 'static,
        Fut: Future<Output = (Self::Lease, O)>,
    {
        Prepared::new(self, operation, input, factory)
    }
}
impl<S: Send + 'static, I, Role> WriteOpaque<S, I, Role> for &AktorTask<S, Role> {
    type Output<Fut: Future>
        = Prepared<S, I, Fut>
    where
        Fut::Output: CallOutput;

    fn dispatch<F, Fut, O>(
        self,
        operation: AktorOperation,
        _: F,
        input: I,
        factory: fn(Self::Lease, I) -> Fut,
    ) -> Self::Output<Fut>
    where
        F: for<'s> AsyncFnOnce(&'s mut S, I) -> O + Send + 'static,
        O: 'static,
        Fut: Future<Output = (Self::Lease, O)>,
    {
        Prepared::new(self, operation, input, factory)
    }
}

impl<S, I, O, Fut> SendRequest for Prepared<S, I, Fut>
where
    S: Send + 'static,
    I: Send + 'static,
    O: Send + 'static,
    Fut: Future<Output = (AktorTaskState<S>, O)> + Send + 'static,
{
    type Send = AktorTaskSend<S, O>;

    fn send(self) -> Self::Send {
        self.into_future().send()
    }
}
impl<S, I, O, Fut> TimeoutRequest for Prepared<S, I, Fut>
where
    S: Send + 'static,
    I: Send + 'static,
    O: Send + 'static,
    Fut: Future<Output = (AktorTaskState<S>, O)> + Send + 'static,
{
    type Timed = crate::AktorTimeout<AktorTaskRequest<S, O>>;

    fn timeout(self, duration: Duration) -> Self::Timed {
        self.into_future().timeout(duration)
    }
}
impl<S, I, Fut> CastRequest for Prepared<S, I, Fut>
where
    S: Send + 'static,
    I: Send + 'static,
    Fut: Future<Output = (AktorTaskState<S>, ())> + Send + 'static,
{
    type Output = ();
    type Cast = AktorTaskCast<S>;

    fn cast(self) -> Self::Cast {
        self.cast()
    }
}
