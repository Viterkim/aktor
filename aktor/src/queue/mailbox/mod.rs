mod impls;

pub use impls::channel;

use super::{Admission, HandleInner};
use crate::{
    AktorOperation,
    lock::{Mutex, lock},
    report::{Looked, PushWatch, PushesNeverRan, Stuck, piled_up},
    serve::Mail,
    waker::Theirs,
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
    places: usize,
    last_call: u64,
    waiting_calls: VecDeque<(u64, M)>,
    messages: VecDeque<(M, Slot)>,
    services: usize,
    watch: PushWatch,
    waiting: Option<Arc<Theirs>>,
    nudged: bool,
    watching: Theirs,
    told: bool,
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
    owner: Option<Arc<Theirs>>,
    cancelled: bool,
}

pub struct Sender<M>(Arc<Queue<M>>);

#[cfg(aktor_browser_threads)]
pub struct InCall<M>(Arc<Queue<M>>);

pub struct Receiver<M> {
    queue: Arc<Queue<M>>,
    wake: Option<Arc<Theirs>>,
}

pub struct Queued<M: Mail> {
    sender: Arc<HandleInner<M>>,
    call: u64,
    answered: bool,
}
