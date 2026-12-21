mod impls;
#[cfg(feature = "remote")]
mod retry;

#[cfg(feature = "remote")]
pub use retry::Retried;

// Macro output compiles in the user's crate, so this checks aktor's remote feature.
#[doc(hidden)]
#[macro_export]
#[cfg(feature = "remote")]
macro_rules! __aktor_remote {
    ($($item:item)*) => { $($item)* };
}

#[doc(hidden)]
#[macro_export]
#[cfg(not(feature = "remote"))]
macro_rules! __aktor_remote {
    ($($item:item)*) => {};
}

use crate::{latest::Factory, operation::AktorOperation};
use core::future::{Future, IntoFuture};

pub trait PushRequest: Future {
    type Reply: Future<Output = Self::Output>;

    fn push(self) -> Self::Reply;
}

#[cfg(feature = "remote")]
pub trait RetryRequest: Sized {
    type Options;

    fn retry(self, options: Self::Options) -> Self;
}

/// You can use `.into_future()` to pin or poll the call from an `#[aktor]` function yourself.
#[must_use = "await the call, push it, or make a latest session"]
pub struct AktorCall<T, I, R, L = ()> {
    target: T,
    input: I,
    request: fn(T, I, AktorOperation) -> R,
    factory: L,
    operation: AktorOperation,
}
