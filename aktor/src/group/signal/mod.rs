mod impls;
pub use impls::channel;

use crate::{
    cross_core::event::{Event, Listener},
    local::panic::Payload,
    threads::lock::Mutex,
};
use portable_atomic_util::Arc;
use std::sync::MutexGuard;

struct Shared<T> {
    state: Mutex<State<T>>,
    changed: Arc<Event>,
    /// Where a panicking waker goes, the group that owns the signal.
    record: Record,
}

pub type Record = Box<dyn Fn(&Payload) + Send + Sync>;

struct State<T> {
    value: T,
    revision: u64,
    closed: bool,
}

pub struct Sender<T> {
    shared: Arc<Shared<T>>,
}

pub struct Receiver<T> {
    shared: Arc<Shared<T>>,
    listener: Listener,
    revision: u64,
}

pub struct Ref<'a, T> {
    state: MutexGuard<'a, State<T>>,
}
