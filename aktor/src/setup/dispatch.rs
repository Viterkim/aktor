use super::AktorStarted;
use crate::dispatch::{
    CallOutput, ReadCall, ReadOpaque, ReadState, WriteCall, WriteOpaque, WriteState,
};
use crate::latest::TypedSession;
use crate::operation::AktorOperation;
use core::future::Future;

macro_rules! dispatch {
    ($access:ident, $call:ident, $opaque:ident, [$($mutable:tt)*]) => {
        impl<'a, G, H, S: 'static, R> $access<S, R, AktorStarted<H, G>> for &'a AktorStarted<H, G>
        where
            &'a H: $access<S, R>,
        {
            type Lease = <&'a H as $access<S, R>>::Lease;
        }

        impl<'a, G, I, O: 'static, H, S: 'static, R> $call<S, I, O, R, AktorStarted<H, G>> for &'a AktorStarted<H, G>
        where
            &'a H: $call<S, I, O, R>,
        {
            type Request<Fut> = <&'a H as $call<S, I, O, R>>::Request<Fut>;

            fn dispatch<F, Fut>(self, operation: AktorOperation, function: F, input: I, factory: fn(Self::Lease, I) -> Fut) -> Self::Request<Fut>
            where
                F: for<'s> AsyncFnOnce(&'s $($mutable)* S, I) -> O + Send + 'static,
                Fut: Future<Output = (Self::Lease, O)>,
            {
                $call::dispatch(&**self, operation, function, input, factory)
            }
        }

        impl<'a, G, I, H, S: 'static, R> $opaque<S, I, R, AktorStarted<H, G>> for &'a AktorStarted<H, G>
        where
            &'a H: $opaque<S, I, R>,
        {
            type Output<Fut: Future> = <&'a H as $opaque<S, I, R>>::Output<Fut> where Fut::Output: CallOutput;

            fn dispatch<F, Fut, O: 'static>(self, operation: AktorOperation, function: F, input: I, factory: fn(Self::Lease, I) -> Fut) -> Self::Output<Fut>
            where
                F: for<'s> AsyncFnOnce(&'s $($mutable)* S, I) -> O + Send + 'static,
                Fut: Future<Output = (Self::Lease, O)>,
            {
                $opaque::dispatch(&**self, operation, function, input, factory)
            }
        }
    };
}

dispatch!(ReadState, ReadCall, ReadOpaque, []);
dispatch!(WriteState, WriteCall, WriteOpaque, [mut]);

impl<'a, G, H, S, I, O, L, R, C> TypedSession<S, I, O, L, R, C> for &'a AktorStarted<H, G>
where
    &'a H: TypedSession<S, I, O, L, R, C>,
{
    type Sender<Fut> = <&'a H as TypedSession<S, I, O, L, R, C>>::Sender<Fut>;
    type Results = <&'a H as TypedSession<S, I, O, L, R, C>>::Results;

    fn session<F, Fut>(
        self,
        operation: AktorOperation,
        function: F,
        factory: fn(L, I) -> Fut,
    ) -> (Self::Sender<Fut>, Self::Results)
    where
        F: for<'s> AsyncFnOnce(&'s mut S, I) -> O + Clone + Send + 'static,
        Fut: Future<Output = (L, O)>,
    {
        TypedSession::session(&**self, operation, function, factory)
    }
}

impl<'a, H, G, S, I, O, Role, Codec> crate::dispatch::Transport<S, I, O, Role, Codec>
    for &'a AktorStarted<H, G>
where
    &'a H: crate::dispatch::Transport<S, I, O, Role, Codec>,
{
    type Request = <&'a H as crate::dispatch::Transport<S, I, O, Role, Codec>>::Request;

    fn request(self, operation: AktorOperation, input: I) -> Self::Request {
        crate::dispatch::Transport::request(&**self, operation, input)
    }
}

impl<'a, H, G, S, I, O, Role, C> crate::latest::WorkerSession<S, I, O, Role, C>
    for &'a AktorStarted<H, G>
where
    &'a H: crate::latest::WorkerSession<S, I, O, Role, C>,
{
    type Sender = <&'a H as crate::latest::WorkerSession<S, I, O, Role, C>>::Sender;
    type Results = <&'a H as crate::latest::WorkerSession<S, I, O, Role, C>>::Results;

    fn open_session(self, operation: AktorOperation) -> (Self::Sender, Self::Results) {
        crate::latest::WorkerSession::open_session(&**self, operation)
    }
}
