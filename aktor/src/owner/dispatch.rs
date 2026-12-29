use super::*;
use crate::{
    dispatch::{OnHandle, OwnedState, ReadCall, ReadState, WriteCall, WriteState},
    message::{AktorRequest, body::Body},
    operation::AktorOperation,
};
use core::future::Future;

impl<S: 'static, I: Send + 'static, O: Send + 'static, Role: 'static>
    crate::latest::Session<S, I, O, Role> for &Aktor<S, Role>
{
    type Sender = crate::message::AktorLatestSender<I>;
    type Results = crate::message::AktorLatestResults<O>;

    fn open<F>(self, operation: AktorOperation, function: F) -> (Self::Sender, Self::Results)
    where
        F: Body<S, I, O> + Clone,
    {
        crate::latest::Session::open(&self.handle, operation, function)
    }
}

impl<S: 'static, I: Send + 'static, O: Send + 'static, Role> ReadCall<S, I, O, Role, OnHandle>
    for &Aktor<S, Role>
{
    type Request<F, Fut> = AktorRequest<S, O>;

    #[inline(always)]
    fn dispatch<F, W, Fut>(
        self,
        operation: AktorOperation,
        function: F,
        input: I,
        factory: W,
    ) -> Self::Request<F, Fut>
    where
        F: Body<S, I, O>,
        W: FnOnce(Self::Lease, I) -> Fut,
        Fut: Future<Output = (Self::Lease, O)>,
    {
        ReadCall::dispatch(&self.handle, operation, function, input, factory)
    }
}

impl<S: 'static, I: Send + 'static, O: Send + 'static, Role> WriteCall<S, I, O, Role, OnHandle>
    for &Aktor<S, Role>
{
    type Request<F, Fut> = AktorRequest<S, O>;

    #[inline(always)]
    fn dispatch<F, W, Fut>(
        self,
        operation: AktorOperation,
        function: F,
        input: I,
        factory: W,
    ) -> Self::Request<F, Fut>
    where
        F: Body<S, I, O>,
        W: FnOnce(Self::Lease, I) -> Fut,
        Fut: Future<Output = (Self::Lease, O)>,
    {
        WriteCall::dispatch(&self.handle, operation, function, input, factory)
    }
}

impl<S: 'static, Role> ReadState<S, Role, OnHandle> for &Aktor<S, Role> {
    type Lease = OwnedState<S>;
}
impl<S: 'static, Role> WriteState<S, Role, OnHandle> for &Aktor<S, Role> {
    type Lease = OwnedState<S>;
}

impl<S, I, O, Lease, Role, Wire> crate::latest::TypedSession<S, I, O, Lease, Role, Wire>
    for &Aktor<S, Role>
where
    Self: crate::latest::Session<S, I, O, Role>,
{
    type Sender<F, Fut> = <Self as crate::latest::Session<S, I, O, Role>>::Sender;
    type Results = <Self as crate::latest::Session<S, I, O, Role>>::Results;

    #[inline(always)]
    fn session<F, Fut>(
        self,
        operation: AktorOperation,
        function: F,
    ) -> (Self::Sender<F, Fut>, Self::Results)
    where
        F: Body<S, I, O> + Clone,
    {
        crate::latest::Session::open(self, operation, function)
    }
}
