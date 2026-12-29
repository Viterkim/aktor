use super::*;
use crate::{
    dispatch::{OnHandle, OwnedState, ReadCall, ReadState, WriteCall, WriteState},
    message::body::{Body, Packed, boxed},
};
use core::future::Future;

impl<'a, S: 'static, I: 'static, O: 'static, Role, Member: Copy + Send + Sync + 'static>
    ReadCall<S, I, O, Role, OnHandle> for &'a AktorLocal<S, Role, Member>
{
    type Request<F, Fut> = AktorLocalRequest<'a, S, O, Role>;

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
        let call = Packed::new(input, function.kept());
        AktorLocalRequest::with(self, operation, boxed::<S, I, O, F>, call)
    }
}

impl<'a, S: 'static, I: 'static, O: 'static, Role, Member: Copy + Send + Sync + 'static>
    WriteCall<S, I, O, Role, OnHandle> for &'a AktorLocal<S, Role, Member>
{
    type Request<F, Fut> = AktorLocalRequest<'a, S, O, Role>;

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
        let call = Packed::new(input, function.kept());
        AktorLocalRequest::with(self, operation, boxed::<S, I, O, F>, call)
    }
}

impl<S: 'static, Role, Member: Copy + Send + Sync + 'static> ReadState<S, Role, OnHandle>
    for &AktorLocal<S, Role, Member>
{
    type Lease = OwnedState<S>;
}
impl<S: 'static, Role, Member: Copy + Send + Sync + 'static> WriteState<S, Role, OnHandle>
    for &AktorLocal<S, Role, Member>
{
    type Lease = OwnedState<S>;
}
