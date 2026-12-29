mod impls;

pub use impls::channel;

use super::{Admission, HandleInner};
use crate::{
    AktorOperation,
    lock::{Mutex, lock},
    report::{PushWatch, PushesNeverRan, Stuck, piled_up},
    serve::Mail,
    waker::StoredWaker,
};
use std::{
    collections::VecDeque,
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
    #[cfg(aktor_browser_threads)]
    running: Mutex<Option<M>>,
}

struct Entries<M> {
    receiving: bool,
    available: usize,
    last_call: u64,
    waiting_calls: VecDeque<(u64, M)>,
    messages: VecDeque<(M, Slot)>,
    services: usize,
    watch: PushWatch,
    receiver_waker: Option<Arc<StoredWaker>>,
    nudged: bool,
    nudge_waker: StoredWaker,
    pushes_reported: bool,
}

#[derive(Clone, Copy)]
enum Slot {
    Call(u64),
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
    owner: Option<Arc<StoredWaker>>,
    skip_wake: bool,
}

pub struct Sender<M>(Arc<Queue<M>>);

#[cfg(aktor_browser_threads)]
pub struct InCall<M>(Arc<Queue<M>>);

pub struct Receiver<M> {
    queue: Arc<Queue<M>>,
    wake: Option<Arc<StoredWaker>>,
}

pub struct Queued<M: Mail> {
    handle: Arc<HandleInner<M>>,
    call: u64,
    answered: bool,
}
