use core::{future::Future, time::Duration};

pub trait PushRequest: Future {
    type Reply: Future<Output = Self::Output>;

    fn push(self) -> Self::Reply;
}

pub trait SendRequest {
    type Send: Future;

    fn send(self) -> Self::Send;
}

#[diagnostic::on_unimplemented(
    message = "`cast` only works on functions that return `()`",
    label = "this function returns something",
    note = "to ignore what it returns, use `.send().await` and drop the reply"
)]
pub trait CastRequest {
    type Output;
    type Cast: Future<Output = Self::Output>;

    fn cast(self) -> Self::Cast;
}

pub trait TimeoutRequest {
    type Timed;

    fn timeout(self, duration: Duration) -> Self::Timed;
}

#[cfg(feature = "remote")]
pub trait RetryRequest: Sized {
    type Options;

    fn retry(self, options: Self::Options) -> Self;
}
