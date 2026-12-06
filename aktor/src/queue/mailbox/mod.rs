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
    waiting: Option<Waker>,
    nudged: bool,
    watching: Option<Waker>,
}

struct Messages<M> {
    slots: VecDeque<Option<(M, Slot)>>,
    // Maps session ID to front + index so popping the front keeps entries valid.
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

pub enum Received<M> {
    Message(M),
    Closed,
    Nudged,
}

#[must_use]
pub struct Ready(Option<Waker>);

pub struct Sender<M>(Arc<Queue<M>>);

pub struct Receiver<M>(Arc<Queue<M>>);

pub enum Permit<'a> {
    Borrowed(SemaphorePermit<'a>),
    Owned(OwnedSemaphorePermit),
}
