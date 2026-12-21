mod driver;
mod impls;
#[cfg(test)]
mod tests;

pub use driver::LatestErr;

use crate::{
    AktorDeliveryOutcome, AktorRetryOptions, Cause,
    client::{Active, Client, Inner},
    lock::{Mutex, MutexGuard},
    wire::{self, Message},
};
use aktor::{
    AktorOperation,
    latest::{InstallSender, SendLatest, TypedSession},
    worker::Codec,
};
use er::*;
use pakke::PakError;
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

type CodecResult<T> = Result<T, PakError>;

/// In a `#[aktor(remote, latest)]` session, sending again replaces any pending input and drops any unread result.
pub struct LatestSender<I> {
    input: Arc<dyn Input<I> + Send + Sync>,
}

pub struct LatestResults<I, O> {
    operation: AktorOperation,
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
