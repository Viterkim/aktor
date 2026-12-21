mod impls;

pub use impls::{RequestErr, RetryOptionsErr};

use crate::{AktorDeliveryOutcome, Cause, client::Inner};
use aktor::{AktorOperation, frame::Payload, worker::Codec};
use er::*;
use std::{
    future::Future,
    marker::PhantomData,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::Duration,
};
use tokio::sync::watch;

#[derive(Clone, Copy, Debug)]
pub struct AktorRetryOptions {
    /// Total attempts, including the first one.
    pub attempts: core::num::NonZeroUsize,
    /// Budget for each attempt, including connection and queueing.
    pub timeout: Duration,
}

type Answer = Pin<Box<dyn Future<Output = ErResult<Payload<'static>, RequestErr>> + Send>>;

/// With `.retry(..)` a lost reply can mean running the same call twice.
#[must_use = "await the request"]
pub struct Request<I, O, C> {
    inner: Arc<Inner>,
    operation: AktorOperation,
    input: Option<I>,
    options: watch::Sender<AktorRetryOptions>,
    running: Option<Answer>,
    codec: PhantomData<fn() -> (C, O)>,
}
