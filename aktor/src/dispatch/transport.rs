use super::*;
use core::ops::{Deref, DerefMut};

macro_rules! dispatch {
    ($name:ident, $call:ident, $lease:ident) => {
        #[doc(hidden)]
        #[diagnostic::on_unimplemented(
            message = "`{Self}` can't run this function",
            note = "Check the actor's state type. An actor on another thread needs Send + 'static arguments and results. Remote clients can only call #[aktor(remote)] functions. Derive Pak for the arguments and result of a worker call."
        )]
        pub trait $name<Mode, D: Described> {
            type Lease: $lease<Target = D::State>;
            type Request<F, Fut>: crate::call::Request;

            fn request<F, W, Fut>(
                self,
                input: D::Input,
                operation: AktorOperation,
                function: F,
                factory: W,
            ) -> Self::Request<F, Fut>
            where
                D: 'static,
                F: Body<D::State, D::Input, D::Output>,
                W: FnOnce(Self::Lease, D::Input) -> Fut,
                Fut: Future<Output = (Self::Lease, D::Output)>;
        }

        impl<T, D, Mode> $name<Native<Mode>, D> for T
        where
            D: Described,
            T: $call<D::State, D::Input, D::Output, D::Role, Mode>,
        {
            type Lease = T::Lease;
            type Request<F, Fut> = T::Request<F, Fut>;

            #[inline(always)]
            fn request<F, W, Fut>(
                self,
                input: D::Input,
                operation: AktorOperation,
                function: F,
                factory: W,
            ) -> Self::Request<F, Fut>
            where
                D: 'static,
                F: Body<D::State, D::Input, D::Output>,
                W: FnOnce(Self::Lease, D::Input) -> Fut,
                Fut: Future<Output = (Self::Lease, D::Output)>,
            {
                $call::dispatch(self, operation, function, input, factory)
            }
        }
        impl<T, D> $name<Remote, D> for T
        where
            D: Described,
            T: Transport<D::State, D::Input, D::Output, D::Role, D::Codec>,
        {
            type Lease = OwnedState<D::State>;
            type Request<F, Fut> = T::Request;

            #[inline(always)]
            fn request<F, W, Fut>(
                self,
                input: D::Input,
                operation: AktorOperation,
                _: F,
                _: W,
            ) -> Self::Request<F, Fut>
            where
                D: 'static,
                F: Body<D::State, D::Input, D::Output>,
                W: FnOnce(Self::Lease, D::Input) -> Fut,
                Fut: Future<Output = (Self::Lease, D::Output)>,
            {
                Transport::request(self, operation, input)
            }
        }
    };
}

dispatch!(ReadDispatch, ReadCall, Deref);
dispatch!(WriteDispatch, WriteCall, DerefMut);

#[doc(hidden)]
#[derive(Debug)]
pub struct Borrowed;

impl<'a, T, D> ReadDispatch<Borrowed, D> for &'a T
where
    D: Described<State: 'a>,
    T: Deref<Target = D::State>,
{
    type Lease = &'a D::State;
    type Request<F, Fut> = Direct<Fut>;

    #[inline(always)]
    fn request<F, W, Fut>(
        self,
        input: D::Input,
        _: AktorOperation,
        _: F,
        factory: W,
    ) -> Self::Request<F, Fut>
    where
        D: 'static,
        F: Body<D::State, D::Input, D::Output>,
        W: FnOnce(Self::Lease, D::Input) -> Fut,
        Fut: Future<Output = (Self::Lease, D::Output)>,
    {
        Direct::new(factory(self, input))
    }
}
