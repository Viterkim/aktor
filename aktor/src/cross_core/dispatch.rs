use super::request::{ReadBody, WriteBody};
use super::*;
use crate::dispatch::{
    CallOutput, OwnedState, ReadCall, ReadOpaque, ReadState, WriteCall, WriteOpaque, WriteState,
};
use core::{future::Future, ops::AsyncFnOnce};

impl<S: 'static, Role, Member: Copy + Send + Sync + 'static> ReadState<S, Role>
    for &Handle<S, Role, Member>
{
    type Lease = OwnedState<S>;
}
impl<S: 'static, Role, Member: Copy + Send + Sync + 'static> WriteState<S, Role>
    for &Handle<S, Role, Member>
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
> ReadCall<S, I, O, Role> for &'a Handle<S, Role, Member>
{
    type Request<Fut> = Request<'a, S, I, O, Role>;

    fn dispatch<F, Fut>(
        self,
        operation: Operation,
        function: F,
        input: I,
        _: fn(Self::Lease, I) -> Fut,
    ) -> Self::Request<Fut>
    where
        F: for<'s> AsyncFnOnce(&'s S, I) -> O + Send + 'static,
        Fut: Future<Output = (Self::Lease, O)>,
    {
        Request::new(self, operation, Box::new(ReadBody(function)), input)
    }
}
impl<
    'a,
    S: 'static,
    I: Send + 'static,
    O: Send + 'static,
    Role,
    Member: Copy + Send + Sync + 'static,
> WriteCall<S, I, O, Role> for &'a Handle<S, Role, Member>
{
    type Request<Fut> = Request<'a, S, I, O, Role>;

    fn dispatch<F, Fut>(
        self,
        operation: Operation,
        function: F,
        input: I,
        _: fn(Self::Lease, I) -> Fut,
    ) -> Self::Request<Fut>
    where
        F: for<'s> AsyncFnOnce(&'s mut S, I) -> O + Send + 'static,
        Fut: Future<Output = (Self::Lease, O)>,
    {
        Request::new(self, operation, Box::new(WriteBody(function)), input)
    }
}
impl<'a, S: 'static, I: Send + 'static, Role, Member: Copy + Send + Sync + 'static>
    ReadOpaque<S, I, Role> for &'a Handle<S, Role, Member>
{
    type Output<Fut: Future>
        = Request<'a, S, I, <Fut::Output as CallOutput>::Output, Role>
    where
        Fut::Output: CallOutput;

    fn dispatch<F, Fut, O>(
        self,
        operation: Operation,
        function: F,
        input: I,
        _: fn(Self::Lease, I) -> Fut,
    ) -> Self::Output<Fut>
    where
        F: for<'s> AsyncFnOnce(&'s S, I) -> O + Send + 'static,
        O: 'static,
        Fut: Future<Output = (Self::Lease, O)>,
    {
        Request::new(self, operation, Box::new(ReadBody(function)), input)
    }
}
impl<'a, S: 'static, I: Send + 'static, Role, Member: Copy + Send + Sync + 'static>
    WriteOpaque<S, I, Role> for &'a Handle<S, Role, Member>
{
    type Output<Fut: Future>
        = Request<'a, S, I, <Fut::Output as CallOutput>::Output, Role>
    where
        Fut::Output: CallOutput;

    fn dispatch<F, Fut, O>(
        self,
        operation: Operation,
        function: F,
        input: I,
        _: fn(Self::Lease, I) -> Fut,
    ) -> Self::Output<Fut>
    where
        F: for<'s> AsyncFnOnce(&'s mut S, I) -> O + Send + 'static,
        O: 'static,
        Fut: Future<Output = (Self::Lease, O)>,
    {
        Request::new(self, operation, Box::new(WriteBody(function)), input)
    }
}
