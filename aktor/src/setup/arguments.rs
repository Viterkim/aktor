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
