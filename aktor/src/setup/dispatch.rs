use super::{AktorMain, group::AktorSetupGroup};
use crate::dispatch::{OnHandle, ReadCall, ReadState, WriteCall, WriteState};
use crate::latest::TypedSession;
use crate::message::body::Body;
use crate::operation::AktorOperation;
use core::future::Future;

macro_rules! dispatch {
    ($access:ident, $call:ident) => {
        impl<'a, G: AktorSetupGroup, H, S, R> $access<S, R, AktorMain<H, G>> for &'a AktorMain<H, G>
        where
            &'a H: $access<S, R, OnHandle>,
        {
            type Lease = <&'a H as $access<S, R, OnHandle>>::Lease;
        }

        impl<'a, G: AktorSetupGroup, I, O, H, S, R> $call<S, I, O, R, AktorMain<H, G>>
            for &'a AktorMain<H, G>
        where
            &'a H: $call<S, I, O, R, OnHandle>,
        {
            type Request<F, Fut> = <&'a H as $call<S, I, O, R, OnHandle>>::Request<F, Fut>;

            #[inline(always)]
            fn dispatch<F, W, Fut>(
                self,
                operation: AktorOperation,
                function: F,
                input: I,
                factory: W,
            ) -> Self::Request<F, Fut>
            where
                S: 'static,
                I: 'static,
                O: 'static,
                F: Body<S, I, O>,
                W: FnOnce(Self::Lease, I) -> Fut,
                Fut: Future<Output = (Self::Lease, O)>,
            {
                $call::dispatch(&**self, operation, function, input, factory)
            }
        }
    };
}

impl<H, G: AktorSetupGroup> crate::dispatch::HandleMode for AktorMain<H, G> {}

dispatch!(ReadState, ReadCall);
dispatch!(WriteState, WriteCall);

impl<'a, G: AktorSetupGroup, H, S, I, O, L, R, C> TypedSession<S, I, O, L, R, C>
    for &'a AktorMain<H, G>
where
    &'a H: TypedSession<S, I, O, L, R, C>,
{
    type Sender<F, Fut> = <&'a H as TypedSession<S, I, O, L, R, C>>::Sender<F, Fut>;
    type Results = <&'a H as TypedSession<S, I, O, L, R, C>>::Results;

    #[inline(always)]
    fn session<F, Fut>(
        self,
        operation: AktorOperation,
        function: F,
    ) -> (Self::Sender<F, Fut>, Self::Results)
    where
        F: Body<S, I, O> + Clone,
    {
        TypedSession::session(&**self, operation, function)
    }
}

impl<'a, H, G: AktorSetupGroup, S, I, O, Role, Codec>
    crate::dispatch::Transport<S, I, O, Role, Codec> for &'a AktorMain<H, G>
where
    &'a H: crate::dispatch::Transport<S, I, O, Role, Codec>,
{
    type Request = <&'a H as crate::dispatch::Transport<S, I, O, Role, Codec>>::Request;

    fn request(self, operation: AktorOperation, input: I) -> Self::Request {
        crate::dispatch::Transport::request(&**self, operation, input)
    }
}

impl<'a, H, G: AktorSetupGroup, S, I, O, Role, C> crate::latest::WorkerSession<S, I, O, Role, C>
    for &'a AktorMain<H, G>
where
    &'a H: crate::latest::WorkerSession<S, I, O, Role, C>,
{
    type Sender = <&'a H as crate::latest::WorkerSession<S, I, O, Role, C>>::Sender;
    type Results = <&'a H as crate::latest::WorkerSession<S, I, O, Role, C>>::Results;

    fn open_session(self, operation: AktorOperation) -> (Self::Sender, Self::Results) {
        crate::latest::WorkerSession::open_session(&**self, operation)
    }
}
