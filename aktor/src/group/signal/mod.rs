mod impls;

pub use impls::channel;

use crate::{
    few::Few,
    lock::{Mutex, MutexGuard},
    waker::Theirs,
};
use core::marker::PhantomData;
use std::sync::Arc;

pub struct Signal<T>(Mutex<State<T>>);

pub trait Has<T> {
    fn signal(&self) -> &Signal<T>;
}

struct State<T> {
    value: T,
    revision: u64,
    senders: usize,
    waiting: Few<Slot>,
    free: Option<usize>,
}

enum Slot {
    Waiting(Theirs),
    Free { next: Option<usize> },
}

pub struct Sender<T> {
    shared: Arc<Signal<T>>,
}

pub struct Receiver<T, All: Has<T> = Signal<T>> {
    shared: Arc<All>,
    value: PhantomData<fn() -> T>,
    seen: u64,
    // Every send empties the slots, so this slot is only ours while the revision is the same.
    slot: Option<(u64, usize)>,
}

pub struct Ref<'a, T> {
    state: MutexGuard<'a, State<T>>,
}
