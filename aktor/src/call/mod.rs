// Keep this alone in its module. It names the future of the function you called, so rustc builds the whole module
// again whenever that function's body changes.
mod awaited;
mod impls;
#[cfg(aktor_remote)]
mod retry;

pub use awaited::AktorCall;
#[cfg(aktor_remote)]
pub use retry::Retried;

use crate::operation::AktorOperation;
use core::{
    future::Future,
    pin::Pin,
    task::{Context, Poll},
};

/// Types that only the type checker needs. It's a `dyn` because debug info otherwise describes every type in a call
/// again for every function and module.
#[doc(hidden)]
pub trait Named<T: ?Sized> {}

#[doc(hidden)]
pub type Names<'n, T> = dyn Named<T> + Send + Sync + 'n;

pub trait PushRequest: Future {
    type Reply: Future<Output = Self::Output>;

    fn push(self) -> Self::Reply;
}

#[doc(hidden)]
pub trait Request: Sized {
    type Call<T, I>: From<Built<T, I, Self>>;
    type Sent;
    // Keep it out of the call's own type, or rustc prints each error three times and takes longer for every caller.
    type Body;
}

// Give every request exactly one impl of this. With two to choose from rustc can't say which bound is missing.
#[doc(hidden)]
#[diagnostic::on_unimplemented(
    message = "a call on the state itself can only be awaited",
    label = "this is the state, `.push()` and `.latest()` need a handle"
)]
pub trait Start: Request<Sent: Future + Unpin> {
    fn start(self) -> Self::Sent;

    /// Poll it right after with this same `cx`.
    #[inline(always)]
    fn start_polled(self, _: &Context<'_>) -> Self::Sent {
        self.start()
    }
}

#[cfg(aktor_remote)]
pub trait RetryRequest: Sized {
    type Options;

    fn attempts(self, options: Self::Options) -> Self;
}

#[doc(hidden)]
#[derive(Debug)]
pub struct Built<T, I, R> {
    parts: Parts<T, I>,
    request: RequestFn<T, I, R>,
}

#[doc(hidden)]
#[derive(Debug)]
pub struct Parts<T, I> {
    pub target: T,
    pub input: I,
    pub operation: AktorOperation,
}

type RequestFn<T, I, R> = fn(T, I, AktorOperation) -> R;

#[doc(hidden)]
#[derive(Debug)]
pub enum Unsent<T, I, R: Request> {
    Built {
        parts: Option<Parts<T, I>>,
        request: RequestFn<T, I, R>,
    },
    Sent(R::Sent),
}
