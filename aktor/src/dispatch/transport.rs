use super::*;
use core::ops::{Deref, DerefMut};

macro_rules! dispatch {
    ($name:ident, $call:ident, $lease:ident, $($mutable:tt)?) => {
        #[doc(hidden)]
        #[diagnostic::on_unimplemented(
            note = "Check the actor's state type and role. An actor on another thread needs Send + 'static arguments and results. A remote client only takes #[aktor(remote)] functions. Derive AktorData for the arguments and result of a worker call."
        )]
        pub trait $name<Mode, S: 'static, I, O: 'static, Role = (), Codec = DataCodec> {
            type Lease: $lease<Target = S>;
            type Request<Fut>;

            fn request<F, Fut>(
                self,
                input: I,
                operation: Operation,
                function: F,
                factory: fn(Self::Lease, I) -> Fut,
            ) -> Self::Request<Fut>
            where
                F: for<'s> AsyncFnOnce(&'s $($mutable)? S, I) -> O + Send + 'static,
                Fut: Future<Output = (Self::Lease, O)>;
        }

        impl<T, S: 'static, I, O: 'static, Role, Codec, Mode> $name<Native<Mode>, S, I, O, Role, Codec>
            for T
        where
            T: $call<S, I, O, Role, Mode>,
        {
            type Lease = T::Lease;
            type Request<Fut> = <T as $call<S, I, O, Role, Mode>>::Request<Fut>;

            fn request<F, Fut>(
                self,
                input: I,
                operation: Operation,
                function: F,
                factory: fn(Self::Lease, I) -> Fut,
            ) -> Self::Request<Fut>
            where
                F: for<'s> AsyncFnOnce(&'s $($mutable)? S, I) -> O + Send + 'static,
                Fut: Future<Output = (Self::Lease, O)>,
            {
                <T as $call<S, I, O, Role, Mode>>::dispatch(self, operation, function, input, factory)
            }
        }
        impl<T, S: 'static, I, O: 'static, Role, Codec> $name<Remote, S, I, O, Role, Codec>
            for T
        where
            T: Transport<S, I, O, Role, Codec>,
        {
            type Lease = OwnedState<S>;
            type Request<Fut> = <T as Transport<S, I, O, Role, Codec>>::Request;

            fn request<F, Fut>(
                self,
                input: I,
                operation: Operation,
                _: F,
                _: fn(Self::Lease, I) -> Fut,
            ) -> Self::Request<Fut>
            where
                F: for<'s> AsyncFnOnce(&'s $($mutable)? S, I) -> O + Send + 'static,
                Fut: Future<Output = (Self::Lease, O)>,
            {
                <T as Transport<S, I, O, Role, Codec>>::request(self, operation, input)
            }
        }

    };
}

dispatch!(ReadDispatch, ReadCall, Deref,);
dispatch!(WriteDispatch, WriteCall, DerefMut, mut);

/// Selects a direct call on a borrowed state, including a connection behind a transaction.
#[doc(hidden)]
pub struct Borrowed;

impl<'a, T, S: 'static, I, O: 'static, Role, Codec> ReadDispatch<Borrowed, S, I, O, Role, Codec>
    for &'a T
where
    T: Deref<Target = S>,
{
    type Lease = &'a S;
    type Request<Fut> = Direct<Fut>;

    fn request<F, Fut>(
        self,
        input: I,
        _: Operation,
        _: F,
        factory: fn(Self::Lease, I) -> Fut,
    ) -> Self::Request<Fut>
    where
        F: for<'s> AsyncFnOnce(&'s S, I) -> O + Send + 'static,
        Fut: Future<Output = (Self::Lease, O)>,
    {
        Direct::new(factory(self, input))
    }
}
