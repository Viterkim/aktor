mod impls;
use core::future::Future;

#[cfg(any(aktor_dedicated, feature = "bevy"))]
#[diagnostic::on_unimplemented(
    message = "`{Self}` can't be used as a `start` or `work` here",
    label = "has to be async, like `async || ...` or `async move || ...`"
)]
pub trait CallStart<Args> {
    type Future: Future;
    fn call(self, args: Args) -> Self::Future;
}

#[diagnostic::on_unimplemented(
    message = "`{Self}` can't be used as a `start` or `work` here",
    label = "has to be async, like `async || ...` or `async move || ...`"
)]
pub trait LocalStart<Args> {
    type Output;
    fn local_call(self, args: Args) -> impl Future<Output = Self::Output>;
}

pub trait Earlier {
    type View<'a>: Copy
    where
        Self: 'a;
}

// Keep the actual handle types in the list so Rust can infer a unique position from an argument.
pub trait Handles {
    type Types;
}

#[diagnostic::on_unimplemented(
    message = "this initializer needs an earlier actor with handle type `{H}`"
)]
pub trait At<I, H, Types>: Earlier {
    fn handle<'a>(view: Self::View<'a>, prerequisites: &mut alloc::vec::Vec<crate::ActorId>) -> H
    where
        Self: 'a;
}

#[diagnostic::on_unimplemented(
    message = "this initializer can only take handles from earlier tuple members",
    label = "this initializer takes handles of type `{Self}`"
)]
pub trait Select<P: Earlier, Indices> {
    fn select<'a>(
        previous: P::View<'a>,
        prerequisites: &mut alloc::vec::Vec<crate::ActorId>,
    ) -> Self
    where
        P: 'a;
}
