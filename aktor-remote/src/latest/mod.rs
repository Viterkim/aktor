mod driver;
mod impls;
#[cfg(test)]
mod tests;

pub use driver::LatestErr;

use crate::{
    AktorDeliveryError, AktorDeliveryOutcome, AktorRefusal, AktorRemoteCause, WireFailure,
    client::{Active, AktorClient, FailedTries, Inner},
    error::tries_again,
    lock::Mutex,
    wire::{self, Message, Progress},
};
use aktor::{
    AktorOperation,
    latest::{InstallSender, SendLatest, TypedSession, WorkerSession},
    message::body::Body,
    worker::Codec,
};
use er::*;
use std::{
    fmt,
    future::{Future, poll_fn},
    num::NonZeroUsize,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll, Waker},
    time::Duration,
};
use tokio::{
    sync::{Notify, watch},
    time::{Instant, sleep_until, timeout_at},
};

type CodecResult<T> = Result<T, String>;

pub struct LatestCodec<I, O> {
    pub encode: fn(&I) -> CodecResult<Vec<u8>>,
    pub decode: fn(&[u8]) -> CodecResult<O>,
}

/// In a remote `latest()` session, sending again replaces any pending input and drops any unread result.
pub struct AktorRemoteLatestSender<I> {
    input: Arc<dyn Input<I> + Send + Sync>,
}

pub struct AktorRemoteLatestResults<I, O> {
    operation: AktorOperation,
    shared: Arc<Shared<I, O>>,
    driver: Option<tokio::task::JoinHandle<()>>,
}

trait Input<I> {
    fn send(&self, input: I);
    fn configure(&self, max_attempts: NonZeroUsize);
    fn clone_sender(&self);
    fn close_sender(&self);
}

struct Shared<I, O> {
    timeout: Duration,
    slot: Mutex<Slot<I, O>>,
    changed: Notify,
    progress: watch::Sender<Progress>,
}

struct Slot<I, O> {
    revision: u64,
    pending: Option<Pending<I>>,
    output: Option<ErResult<O, LatestErr>>,
    terminal: Option<ErTree<LatestErr>>,
    senders: usize,
    discard_output: bool,
    finished: bool,
    wake: Option<Waker>,
    max_attempts: NonZeroUsize,
}

struct Pending<I> {
    input: Option<I>,
    update: Update,
}

#[derive(Er)]
struct EncodeUpdateErr {
    input: &'static str,
}

#[derive(Clone)]
struct Update {
    revision: u64,
    input: Option<Result<Arc<Vec<u8>>, ErSharedTree<EncodeUpdateErr>>>,
    deadline: Instant,
    outcome: AktorDeliveryOutcome,
    uncertain: bool,
}
