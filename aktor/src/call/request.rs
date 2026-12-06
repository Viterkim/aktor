use core::{future::Future, time::Duration};

/// Wait for admission and keep the reply for later.
pub trait SendRequest {
    type Send: Future;

    fn send(self) -> Self::Send;
}

/// Wait for admission of a unit call.
pub trait CastRequest {
    type Output;
    type Cast: Future<Output = Self::Output>;

    fn cast(self) -> Self::Cast;
}

/// Bound the time spent waiting for the call.
pub trait TimeoutRequest {
    type Timed;

    fn timeout(self, duration: Duration) -> Self::Timed;
}

/// Set the retry policy on a remote request or latest sender.
#[cfg(feature = "remote")]
pub trait RetryRequest: Sized {
    type Options;

    fn retry(self, options: Self::Options) -> Self;
}
