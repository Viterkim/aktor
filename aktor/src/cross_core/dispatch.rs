use super::request::{ReadBody, WriteBody};
use super::*;
use crate::dispatch::{
    CallOutput, OwnedState, ReadCall, ReadOpaque, ReadState, WriteCall, WriteOpaque, WriteState,
};
use core::{future::Future, ops::AsyncFnOnce};

impl<S: 'static, Role, Member: Copy + Send + Sync + 'static> ReadState<S, Role>
    for &AktorCrossCore<S, Role, Member>
{
    type Lease = OwnedState<S>;
}
impl<S: 'static, Role, Member: Copy + Send + Sync + 'static> WriteState<S, Role>
    for &AktorCrossCore<S, Role, Member>
{
    type Lease = OwnedState<S>;
}
impl<
    'a,
    S: 'static,
    I: Send + 'static,
    O: Send + 'static,
    Role,
    Member: Copy + Send + Sync + 'static,
> ReadCall<S, I, O, Role> for &'a AktorCrossCore<S, Role, Member>
{
    type Request<Fut> = AktorCrossCoreRequest<'a, S, I, O, Role>;

    fn dispatch<F, Fut>(
        self,
        operation: AktorOperation,
        function: F,
        input: I,
        _: fn(Self::Lease, I) -> Fut,
    ) -> Self::Request<Fut>
    where
        F: for<'s> AsyncFnOnce(&'s S, I) -> O + Send + 'static,
        Fut: Future<Output = (Self::Lease, O)>,
    {
        AktorCrossCoreRequest::new(self, operation, Box::new(ReadBody(function)), input)
    }
}
impl<
    'a,
    S: 'static,
    I: Send + 'static,
    O: Send + 'static,
    Role,
    Member: Copy + Send + Sync + 'static,
> WriteCall<S, I, O, Role> for &'a AktorCrossCore<S, Role, Member>
{
    type Request<Fut> = AktorCrossCoreRequest<'a, S, I, O, Role>;

    fn dispatch<F, Fut>(
        self,
        operation: AktorOperation,
        function: F,
        input: I,
        _: fn(Self::Lease, I) -> Fut,
    ) -> Self::Request<Fut>
    where
        F: for<'s> AsyncFnOnce(&'s mut S, I) -> O + Send + 'static,
        Fut: Future<Output = (Self::Lease, O)>,
    {
        AktorCrossCoreRequest::new(self, operation, Box::new(WriteBody(function)), input)
    }
}
impl<'a, S: 'static, I: Send + 'static, Role, Member: Copy + Send + Sync + 'static>
    ReadOpaque<S, I, Role> for &'a AktorCrossCore<S, Role, Member>
{
    type Output<Fut: Future>
        = AktorCrossCoreRequest<'a, S, I, <Fut::Output as CallOutput>::Output, Role>
    where
        Fut::Output: CallOutput;

    fn dispatch<F, Fut, O>(
        self,
        operation: AktorOperation,
        function: F,
        input: I,
        _: fn(Self::Lease, I) -> Fut,
    ) -> Self::Output<Fut>
    where
        F: for<'s> AsyncFnOnce(&'s S, I) -> O + Send + 'static,
        O: 'static,
        Fut: Future<Output = (Self::Lease, O)>,
    {
        AktorCrossCoreRequest::new(self, operation, Box::new(ReadBody(function)), input)
    }
}
impl<'a, S: 'static, I: Send + 'static, Role, Member: Copy + Send + Sync + 'static>
    WriteOpaque<S, I, Role> for &'a AktorCrossCore<S, Role, Member>
{
    type Output<Fut: Future>
        = AktorCrossCoreRequest<'a, S, I, <Fut::Output as CallOutput>::Output, Role>
    where
        Fut::Output: CallOutput;

    fn dispatch<F, Fut, O>(
        self,
        operation: AktorOperation,
        function: F,
        input: I,
        _: fn(Self::Lease, I) -> Fut,
    ) -> Self::Output<Fut>
    where
        F: for<'s> AsyncFnOnce(&'s mut S, I) -> O + Send + 'static,
        O: 'static,
        Fut: Future<Output = (Self::Lease, O)>,
    {
        AktorCrossCoreRequest::new(self, operation, Box::new(WriteBody(function)), input)
    }
}
