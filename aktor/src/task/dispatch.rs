use super::*;
use crate::dispatch::{
    CallOutput, ReadCall, ReadOpaque, ReadState, WriteCall, WriteOpaque, WriteState,
};
use core::ops::AsyncFnOnce;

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
