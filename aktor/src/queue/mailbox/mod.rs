mod impls;

pub use impls::channel;

use super::{
    Admission, HandleInner,
    lock::{Mutex, lock},
};
use crate::{
    AktorOperation,
    panic::Failure,
    report::{PushWatch, Stuck, piled_up},
};
use core::task::Waker;
use std::{
    collections::{BTreeMap, VecDeque},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};
use tokio::sync::mpsc;

struct Queue<M> {
    entries: Mutex<Entries<M>>,
    admission: Arc<Admission>,
    capacity: usize,
    completed: portable_atomic::AtomicBool,
    prepared: AtomicBool,
    senders_closed: AtomicBool,
}

struct Entries<M> {
    receiving: bool,
    places: usize,
    granted: u128,
    callers: BTreeMap<u128, Option<Waker>>,
    messages: VecDeque<(M, Slot)>,
    services: usize,
    watch: PushWatch,
    waiting: Option<Arc<Waker>>,
    nudged: bool,
    watching: Option<Waker>,
}

#[derive(Clone, Copy)]
enum Slot {
    Call,
    Pushed,
    Service,
}

pub enum Received<M> {
    Message(M),
    Closed,
    Nudged,
}

#[must_use]
pub struct Ready {
    owner: Option<Arc<Waker>>,
    cancelled: bool,
}

pub struct Sender<M>(Arc<Queue<M>>);

pub struct Receiver<M> {
    queue: Arc<Queue<M>>,
    wake: Option<Arc<Waker>>,
}

pub struct Waiting<M> {
    sender: Arc<HandleInner<M>>,
    ticket: u128,
    message: Option<M>,
}
