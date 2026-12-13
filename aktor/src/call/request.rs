use core::{future::Future, time::Duration};

pub trait PushRequest: Future {
    type Reply: Future<Output = Self::Output>;

    fn push(self) -> Self::Reply;
}

pub trait SendRequest {
    type Send: Future;

    fn send(self) -> Self::Send;
}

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
