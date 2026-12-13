use super::*;
use crate::{
    dispatch::{OwnedState, ReadCall, ReadState, WriteCall, WriteState},
    message::AktorRequest,
    operation::AktorOperation,
};
use core::{future::Future, ops::AsyncFnOnce};

impl<S: 'static, I: Send + 'static, O: Send + 'static, Role: 'static>
    crate::latest::Session<S, I, O, Role> for &Aktor<S, Role>
{
    type Sender = crate::message::AktorLatestSender<I>;
    type Results = crate::message::AktorLatestResults<O>;

    fn session<F>(self, operation: AktorOperation, function: F) -> (Self::Sender, Self::Results)
    where
        F: for<'s> core::ops::AsyncFnOnce(&'s mut S, I) -> O + Clone + Send + 'static,
    {
        crate::latest::Session::session(&self.handle, operation, function)
    }
}

impl<S: 'static, I: Send + 'static, O: Send + 'static, Role> ReadCall<S, I, O, Role>
    for &Aktor<S, Role>
{
    type Request<Fut> = AktorRequest<S, O>;

    fn dispatch<F, Fut>(
        self,
        operation: AktorOperation,
        function: F,
        input: I,
        factory: fn(Self::Lease, I) -> Fut,
    ) -> Self::Request<Fut>
    where
        F: for<'s> AsyncFnOnce(&'s S, I) -> O + Send + 'static,
        Fut: Future<Output = (Self::Lease, O)>,
    {
        ReadCall::dispatch(&self.handle, operation, function, input, factory)
    }
}

impl<S: 'static, I: Send + 'static, O: Send + 'static, Role> WriteCall<S, I, O, Role>
    for &Aktor<S, Role>
{
    type Request<Fut> = AktorRequest<S, O>;

    fn dispatch<F, Fut>(
        self,
        operation: AktorOperation,
        function: F,
        input: I,
        factory: fn(Self::Lease, I) -> Fut,
    ) -> Self::Request<Fut>
    where
        F: for<'s> AsyncFnOnce(&'s mut S, I) -> O + Send + 'static,
        Fut: Future<Output = (Self::Lease, O)>,
    {
        WriteCall::dispatch(&self.handle, operation, function, input, factory)
    }
}

impl<S: 'static, Role> ReadState<S, Role> for &Aktor<S, Role> {
    type Lease = OwnedState<S>;
}
impl<S: 'static, Role> WriteState<S, Role> for &Aktor<S, Role> {
    type Lease = OwnedState<S>;
}

impl<S, I, O, Lease, Role, Wire> crate::latest::TypedSession<S, I, O, Lease, Role, Wire>
    for &Aktor<S, Role>
where
    Self: crate::latest::Session<S, I, O, Role>,
{
    type Sender<Fut> = <Self as crate::latest::Session<S, I, O, Role>>::Sender;
    type Results = <Self as crate::latest::Session<S, I, O, Role>>::Results;

    fn session<F, Fut>(
        self,
        operation: AktorOperation,
        function: F,
        _: fn(Lease, I) -> Fut,
    ) -> (Self::Sender<Fut>, Self::Results)
    where
        F: for<'s> AsyncFnOnce(&'s mut S, I) -> O + Clone + Send + 'static,
        Fut: core::future::Future<Output = (Lease, O)>,
    {
        crate::latest::Session::session(self, operation, function)
    }
}
