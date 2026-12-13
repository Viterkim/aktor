use super::*;
use crate::dispatch::{OwnedState, ReadCall, ReadState, WriteCall, WriteState};
use core::{future::Future, ops::AsyncFnOnce};

impl<'a, S: 'static, I: 'static, O: 'static, Role, Clock, Member: Copy + Send + Sync + 'static>
    ReadCall<S, I, O, Role> for &'a AktorLocal<S, Role, Clock, Member>
{
    type Request<Fut> = AktorLocalRequest<'a, S, O, Role, Clock>;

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
        AktorLocalRequest::new(
            self,
            operation,
            async move |state: &mut S, input| function(state, input).await,
            input,
        )
    }
}

impl<'a, S: 'static, I: 'static, O: 'static, Role, Clock, Member: Copy + Send + Sync + 'static>
    WriteCall<S, I, O, Role> for &'a AktorLocal<S, Role, Clock, Member>
{
    type Request<Fut> = AktorLocalRequest<'a, S, O, Role, Clock>;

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
        AktorLocalRequest::new(self, operation, function, input)
    }
}

impl<S: 'static, Role, Clock, Member: Copy + Send + Sync + 'static> ReadState<S, Role>
    for &AktorLocal<S, Role, Clock, Member>
{
    type Lease = OwnedState<S>;
}
impl<S: 'static, Role, Clock, Member: Copy + Send + Sync + 'static> WriteState<S, Role>
    for &AktorLocal<S, Role, Clock, Member>
{
    type Lease = OwnedState<S>;
}
