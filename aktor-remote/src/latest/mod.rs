mod driver;
mod impls;
#[cfg(test)]
mod tests;

pub use driver::LatestErr;

use crate::{
    AktorDeliveryOutcome, AktorRetryOptions, Cause,
    client::{Active, Client, Inner},
    wire::{self, Message},
};
use aktor::{
    AktorOperation,
    data::DataError,
    latest::{InstallSender, SendLatest, TypedSession},
    worker::Codec,
};
use er::*;
use parking_lot::{Mutex, MutexGuard};
use std::{
    future::{Future, poll_fn},
    ops::AsyncFnOnce,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll, Waker},
};
use tokio::{
    sync::{Notify, watch},
    time::{Instant, sleep_until, timeout_at},
};

type CodecResult<T> = Result<T, DataError>;

/// Sends updates to a remote `#[aktor(latest)]` session, replacing any older queued input.
pub struct LatestSender<I> {
    input: Arc<dyn Input<I> + Send + Sync>,
}

/// Receives outputs from a remote `#[aktor(latest)]` session.
pub struct LatestResults<I, O> {
    receipt: crate::receipt::Receipt,
    shared: Arc<Shared<I, O>>,
    driver: Option<tokio::task::JoinHandle<()>>,
}

trait Input<I> {
    fn send(&self, input: I);
    fn configure(&self, options: AktorRetryOptions);
    fn clone_sender(&self);
    fn close_sender(&self);
}

struct Inputs<I, O> {
    shared: Arc<Shared<I, O>>,
}

struct Shared<I, O> {
    receipt: std::sync::Weak<crate::receipt::Pending>,
    slot: Mutex<Slot<I, O>>,
    changed: Notify,
    seen: watch::Sender<u64>,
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
    options: AktorRetryOptions,
}

struct Pending<I> {
    attempts: Vec<ErTree<driver::SessionErr>>,
    input: Option<I>,
    update: Update,
}

#[derive(Er)]
struct EncodeUpdateErr;

#[derive(Clone)]
struct Update {
    revision: u64,
    input: Option<Result<Arc<Vec<u8>>, ErSharedTree<EncodeUpdateErr>>>,
    deadline: Instant,
    outcome: AktorDeliveryOutcome,
    uncertain: bool,
    attempts: usize,
    options: AktorRetryOptions,
}
