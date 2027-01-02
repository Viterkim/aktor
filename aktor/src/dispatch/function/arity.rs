use super::*;
use crate::latest::{AktorLatestOf, SendLatest};

macro_rules! arity {
    ([$($value:ident $argument:ident)*] $input:tt $type:ty) => {
        impl<$($argument,)* O> Signature for fn($($argument),*) -> O {
            type Input = $type;
            type Output = O;
        }

        #[cfg(feature = "testing")]
        impl<E, A, S, $($argument,)* O, R, C> Function<E, A, S, fn($($argument),*) -> O, R, C>
        where
            Self: Described<Export = E, State = S, Input = $type, Output = O, Role = R> + 'static,
            E: Export<Function = Self>,
        {
            /// Create a preset handler that answers calls to this function in tests.
            pub fn handler(
                mut function: impl AsyncFnMut($($argument),*) -> O + Send + 'static,
            ) -> crate::testing::Handler<S, R> {
                crate::testing::handler::<Self, _>(async move |$input: $type| {
                    function($($value),*).await
                })
            }
        }

        impl<E, A, S, $($argument,)* O, R, C, X>
            AktorLatestOf<Function<E, A, S, fn($($argument),*) -> O, R, C>, X>
        where
            Function<E, A, S, fn($($argument),*) -> O, R, C>: Described<Input = $type>,
        {
            /// Replaces any pending input and drops any unread result.
            #[allow(clippy::too_many_arguments)]
            pub fn send(&self, $($value: $argument),*)
            where
                X: SendLatest<$type>,
            {
                self.inner.send($input);
            }
        }

        generic!(Read ReadDispatch Reading read ReadExport [$($value $argument)*] $input $type);
        generic!(Write WriteDispatch Writing write Export [$($value $argument)*] $input $type);
    };
}

macro_rules! generic {
    ($access:ident $dispatch:ident $call:ident $function:ident $export:ident [$($value:ident $argument:ident)*] $input:tt $type:ty) => {
        impl<E, S, $($argument,)* O, R, C>
            Function<E, Generic<$access>, S, fn($($argument),*) -> O, R, C>
        where
            Self: 'static,
            E: $export<Function = Self>,
        {
            /// Call the function with explicit generic arguments, e.g. `read::<u8>::call(&actor)`.
            #[track_caller]
            #[allow(clippy::too_many_arguments)]
            pub fn call<'f, T, Mode, Actual: 'static>(
                app: T,
                $($value: $argument),*
            ) -> $call<
                'f,
                T,
                Mode,
                Function<E, Generic<$access>, S, fn($($argument),*) -> O, Actual, C>,
                impl Future<Output = (T::Lease, O)> + 'f,
            >
            where
                T: $dispatch<Mode, Function<E, Generic<$access>, S, fn($($argument),*) -> O, Actual, C>>
                    + SameRole<Mode, With<R>, Actual>,
            {
                $function(app, $input)
            }
        }
    };
}

macro_rules! arities {
    ([$($value:ident $argument:ident)*]) => {
        arity!([$($value $argument)*] ($($value,)*) ($($argument,)*));
    };
    ([$($value:ident $argument:ident)*] $next:ident $type:ident $($rest:ident)*) => {
        arities!([$($value $argument)*]);
        arities!([$($value $argument)* $next $type] $($rest)*);
    };
}
macro_rules! nested {
    ([$($head:ident $first:ident)*] [$($value:ident $argument:ident)*]) => {
        arity!(
            [$($head $first)* $($value $argument)*]
            ($($head,)* ($($value,)*))
            ($($first,)* ($($argument,)*))
        );
    };
    ($head:tt [$($value:ident $argument:ident)*] $next:ident $type:ident $($rest:ident)*) => {
        nested!($head [$($value $argument)*]);
        nested!($head [$($value $argument)* $next $type] $($rest)*);
    };
}

arities!([] a A1 b A2 c A3 d A4 e A5 f A6 g A7 h A8 i A9 j A10 k A11 l A12);
nested!(
    [a A1 b A2 c A3 d A4 e A5 f A6 g A7 h A8 i A9 j A10 k A11]
    [l A12 m A13]
    n A14 o A15 p A16 q A17 r A18 s A19 t A20 u A21 v A22 w A23
);

#[cfg(feature = "testing")]
impl<E, A, S, I, O, R, C> Function<E, A, S, Many<I, O>, R, C>
where
    Self: Described<Export = E, State = S, Input = I, Output = O, Role = R> + 'static,
    E: Export<Function = Self>,
{
    /// The preset passes all arguments to this handler as one tuple.
    pub fn handler(
        function: impl AsyncFnMut(I) -> O + Send + 'static,
    ) -> crate::testing::Handler<S, R> {
        crate::testing::handler::<Self, _>(function)
    }
}

impl<E, A, S, I, O, R, C, X> AktorLatestOf<Function<E, A, S, Many<I, O>, R, C>, X>
where
    Function<E, A, S, Many<I, O>, R, C>: Described<Input = I>,
{
    /// Pass the arguments as one tuple. This replaces any pending input and drops any unread result.
    pub fn send(&self, input: I)
    where
        X: SendLatest<I>,
    {
        self.inner.send(input);
    }
}
