mod impls;

pub use impls::RequestErr;

use crate::{AktorDeliveryError, AktorDeliveryOutcome, AktorRemoteCause, client::Inner};
use aktor::{AktorOperation, frame::Payload, worker::Codec};
use er::*;
use std::{
    fmt,
    future::Future,
    marker::PhantomData,
    num::NonZeroUsize,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};
use tokio::sync::watch;

type Answer = Pin<Box<dyn Future<Output = ErResult<Payload<'static>, RequestErr>> + Send>>;

/// Await the request to send the call and read the reply. The actor can finish the call
/// even if the client never receives the reply. Only use `.attempts(..)` for calls
/// you can safely repeat.
#[must_use = "await the request"]
pub struct AktorRemoteRequest<I, O, C> {
    inner: Arc<Inner>,
    operation: AktorOperation,
    input: Option<I>,
    max_attempts: watch::Sender<NonZeroUsize>,
    running: Option<Answer>,
    codec: PhantomData<fn() -> (C, O)>,
}
