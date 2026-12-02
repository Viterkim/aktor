use super::*;
use crate::ActorId;
use crate::setup::{GroupCreation, Member};
use alloc::vec::Vec;

impl Earlier for () {
    type View<'a> = ();
}

impl<A: Member, Rest: Earlier> Earlier for (A, Rest) {
    type View<'a>
        = (
        (
            &'a A::Pending,
            fn(GroupCreation, &A::Pending) -> A::Dependency,
            &'a [ActorId],
        ),
        Rest::View<'a>,
    )
    where
        Self: 'a;
}

impl Handles for () {
    type Types = ();
}

impl<A: Member, Rest: Handles> Handles for (A, Rest) {
    type Types = (A::Dependency, Rest::Types);
}

// Each earlier member we skip adds one tuple layer to the index Rust infers.
impl<A: Member, Rest: Earlier, Tail> At<(), A::Dependency, (A::Dependency, Tail)> for (A, Rest) {
    fn handle<'a>(view: Self::View<'a>, prerequisites: &mut Vec<ActorId>) -> A::Dependency
    where
        Self: 'a,
    {
        let ((pending, dependency, owners), _) = view;
        prerequisites.extend_from_slice(owners);
        dependency(GroupCreation, pending)
    }
}

impl<A: Member, Rest, I, H, Head, Tail> At<(I,), H, (Head, Tail)> for (A, Rest)
where
    Rest: At<I, H, Tail>,
{
    fn handle<'a>(view: Self::View<'a>, prerequisites: &mut Vec<ActorId>) -> H
    where
        Self: 'a,
    {
        Rest::handle(view.1, prerequisites)
    }
}

impl<P: Earlier> Select<P, ()> for () {
    fn select<'a>(_: P::View<'a>, _: &mut Vec<ActorId>) -> Self
    where
        P: 'a,
    {
    }
}

#[cfg(any(aktor_dedicated, feature = "bevy"))]
impl<F: FnOnce() -> Fut, Fut: Future> CallStart<()> for F {
    type Future = Fut;

    fn call(self, (): ()) -> Fut {
        self()
    }
}

impl<F: AsyncFnOnce() -> O, O> LocalStart<()> for F {
    type Output = O;

    async fn local_call(self, (): ()) -> O {
        self().await
    }
}

macro_rules! arguments {
    ($($handle:ident $index:ident $value:ident),+) => {
        impl<P, $($handle, $index),+> Select<P, ($($index,)+)> for ($($handle,)+)
        where
            P: Handles $(+ At<$index, $handle, <P as Handles>::Types>)+,
        {
            fn select<'a>(previous: P::View<'a>, prerequisites: &mut Vec<ActorId>) -> Self where P: 'a {
                ($(<P as At<$index, $handle, <P as Handles>::Types>>::handle(previous, prerequisites),)+)
            }
        }

        #[cfg(any(aktor_dedicated, feature = "bevy"))]
        impl<F, Fut, $($handle),+> CallStart<($($handle,)+)> for F
        where
            F: FnOnce($($handle),+) -> Fut,
            Fut: Future,
        {
            type Future = Fut;

            fn call(self, ($($value,)+): ($($handle,)+)) -> Fut {
                self($($value),+)
            }
        }

        impl<F, O, $($handle),+> LocalStart<($($handle,)+)> for F
        where
            F: AsyncFnOnce($($handle),+) -> O,
        {
            type Output = O;

            async fn local_call(self, ($($value,)+): ($($handle,)+)) -> O {
                self($($value),+).await
            }
        }
    };
}

arguments!(A I a);
arguments!(A I a, B J b);
arguments!(A I a, B J b, C K c);
arguments!(A I a, B J b, C K c, D L d);
arguments!(A I a, B J b, C K c, D L d, E M e);
arguments!(A I a, B J b, C K c, D L d, E M e, F1 N f);
arguments!(A I a, B J b, C K c, D L d, E M e, F1 N f, G Q g);
