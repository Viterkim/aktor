mod impls;

pub use impls::{RequestErr, RetryOptionsErr};

use crate::{AktorDeliveryOutcome, Cause, client::Inner};
use aktor::{data::frame::Payload, operation::Operation, worker::Codec};
use er::*;
use std::{
    future::Future,
    marker::PhantomData,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::Duration,
};
use tokio::sync::{oneshot, watch};

/// Retry count and timeout for a remote call or latest session.
#[derive(Clone, Copy, Debug)]
pub struct AktorRetryOptions {
    /// Total attempts, including the first one.
    pub attempts: core::num::NonZeroUsize,
    /// Budget for each attempt, including connection and queueing.
    pub timeout: Duration,
}

type Answer = Pin<Box<dyn Future<Output = ErResult<Payload<'static>, RequestErr>> + Send>>;

struct Execution {
    answer: Answer,
    admitted: oneshot::Receiver<()>,
    detach: Arc<tokio::sync::Notify>,
    receipt: crate::receipt::Receipt,
}

/// Pending remote call that can be awaited directly, configured with `.retry(..)`, or sent for a [`Reply`].
#[must_use = "await the request or explicitly send it"]
pub struct Request<I, O, C> {
    inner: Arc<Inner>,
    operation: Operation,
    input: Option<Box<I>>,
    options: watch::Sender<AktorRetryOptions>,
    running: Option<Execution>,
    codec: PhantomData<fn() -> (C, O)>,
}

/// Future for the result of a remote call after the server admits it.
#[must_use = "await the reply to receive the operation's result"]
pub struct Reply<O> {
    receipt: crate::receipt::Receipt,
    answer: Option<tokio::task::JoinHandle<ErResult<O, RequestErr>>>,
}
