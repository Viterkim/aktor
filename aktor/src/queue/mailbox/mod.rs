mod impls;

pub use impls::channel;

use crate::stopping::StopFlag;
use core::task::Waker;
use parking_lot::Mutex;
use std::{
    collections::{HashMap, VecDeque},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, SemaphorePermit, mpsc};

struct Queue<M> {
    entries: Mutex<Entries<M>>,
    permits: Arc<Semaphore>,
    senders_closed: AtomicBool,
}

struct Entries<M> {
    receiving: bool,
    messages: Messages<M>,
    /// The owner waiting for a message. Kept with the messages, so one lock pops or registers.
    waiting: Option<Waker>,
    /// Something besides a message wants the owner's attention, like a stop or a force.
    nudged: bool,
    /// The owner in the middle of a call, waiting only for a nudge.
    watching: Option<Waker>,
}

struct Messages<M> {
    slots: VecDeque<Option<(M, Slot)>>,
    /// Session ID to front + index, so popping the front leaves the remaining positions valid.
    latest: HashMap<usize, usize>,
    front: usize,
    holes: usize,
}

#[derive(Clone, Copy)]
enum Slot {
    Call,
    Interval,
    Latest(usize),
}

/// What the owner finds in its mailbox.
pub enum Received<M> {
    Message(M),
    Closed,
    /// A stop or a force, the owner looks at those again.
    Nudged,
}

/// Wakes the owner once the lock that pushed the message is gone.
#[must_use]
pub struct Ready(Option<Waker>);

pub struct Sender<M>(Arc<Queue<M>>);

pub struct Receiver<M>(Arc<Queue<M>>);

pub enum Permit<'a> {
    Borrowed(SemaphorePermit<'a>),
    Owned(OwnedSemaphorePermit),
}
