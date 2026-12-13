use super::*;
use crate::dispatch::{CallOutput, ReadOpaque, WriteOpaque};
use core::ops::AsyncFnOnce;

impl<'a, S: 'static, I: 'static, Role, Clock, Member: Copy + Send + Sync + 'static>
    ReadOpaque<S, I, Role> for &'a AktorLocal<S, Role, Clock, Member>
{
    type Output<Fut: Future>
        = AktorLocalRequest<'a, S, <Fut::Output as CallOutput>::Output, Role, Clock>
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
        AktorLocalRequest::new(
            self,
            operation,
            async move |state: &mut S, input| function(state, input).await,
            input,
        )
    }
}

impl<'a, S: 'static, I: 'static, Role, Clock, Member: Copy + Send + Sync + 'static>
    WriteOpaque<S, I, Role> for &'a AktorLocal<S, Role, Clock, Member>
{
    type Output<Fut: Future>
        = AktorLocalRequest<'a, S, <Fut::Output as CallOutput>::Output, Role, Clock>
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
        AktorLocalRequest::new(self, operation, function, input)
    }
}
