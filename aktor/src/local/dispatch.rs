use super::*;
use crate::dispatch::{OwnedState, ReadCall, ReadState, WriteCall, WriteState};
use core::{future::Future, ops::AsyncFnOnce};

impl<'a, S: 'static, I: 'static, O: 'static, Role, Clock, End, Member: Copy + Send + Sync + 'static>
    ReadCall<S, I, O, Role> for &'a Handle<S, Role, Clock, End, Member>
{
    type Request<Fut> = Request<'a, S, O, Role, Clock, End>;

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
        Request::new(
            self,
            operation,
            async move |state: &mut S, input| function(state, input).await,
            input,
        )
    }
}

impl<'a, S: 'static, I: 'static, O: 'static, Role, Clock, End, Member: Copy + Send + Sync + 'static>
    WriteCall<S, I, O, Role> for &'a Handle<S, Role, Clock, End, Member>
{
    type Request<Fut> = Request<'a, S, O, Role, Clock, End>;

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
        Request::new(self, operation, function, input)
    }
}

impl<S: 'static, Role, Clock, End, Member: Copy + Send + Sync + 'static> ReadState<S, Role>
    for &Handle<S, Role, Clock, End, Member>
{
    type Lease = OwnedState<S>;
}
impl<S: 'static, Role, Clock, End, Member: Copy + Send + Sync + 'static> WriteState<S, Role>
    for &Handle<S, Role, Clock, End, Member>
{
    type Lease = OwnedState<S>;
}
