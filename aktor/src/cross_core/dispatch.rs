use super::*;
use crate::{
    dispatch::{OnHandle, OwnedState, ReadCall, ReadState, WriteCall, WriteState},
    message::body::Body,
};
use core::future::Future;

impl<S: 'static, Role, Member: Copy + Send + Sync + 'static> ReadState<S, Role, OnHandle>
    for &AktorCrossCore<S, Role, Member>
{
    type Lease = OwnedState<S>;
}
impl<S: 'static, Role, Member: Copy + Send + Sync + 'static> WriteState<S, Role, OnHandle>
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
> ReadCall<S, I, O, Role, OnHandle> for &'a AktorCrossCore<S, Role, Member>
{
    type Request<F, Fut> = AktorCrossCoreRequest<'a, S, I, O, Role>;

    #[inline(always)]
    fn dispatch<F, W, Fut>(
        self,
        operation: AktorOperation,
        function: F,
        input: I,
        _: W,
    ) -> Self::Request<F, Fut>
    where
        F: Body<S, I, O>,
        W: FnOnce(Self::Lease, I) -> Fut,
        Fut: Future<Output = (Self::Lease, O)>,
    {
        AktorCrossCoreRequest::new(self, operation, function, input)
    }
}
impl<
    'a,
    S: 'static,
    I: Send + 'static,
    O: Send + 'static,
    Role,
    Member: Copy + Send + Sync + 'static,
> WriteCall<S, I, O, Role, OnHandle> for &'a AktorCrossCore<S, Role, Member>
{
    type Request<F, Fut> = AktorCrossCoreRequest<'a, S, I, O, Role>;

    #[inline(always)]
    fn dispatch<F, W, Fut>(
        self,
        operation: AktorOperation,
        function: F,
        input: I,
        _: W,
    ) -> Self::Request<F, Fut>
    where
        F: Body<S, I, O>,
        W: FnOnce(Self::Lease, I) -> Fut,
        Fut: Future<Output = (Self::Lease, O)>,
    {
        AktorCrossCoreRequest::new(self, operation, function, input)
    }
}
