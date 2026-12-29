mod impls;

pub use impls::channel;

use crate::{
    few::Few,
    lock::{Mutex, MutexGuard},
    waker::StoredWaker,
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
    Waiting(StoredWaker),
    Free { next: Option<usize> },
}

pub struct Sender<T> {
    shared: Arc<Signal<T>>,
}

pub struct Receiver<T, All: Has<T> = Signal<T>> {
    shared: Arc<All>,
    value: PhantomData<fn() -> T>,
    seen: u64,
    slot: Option<(u64, usize)>,
}

pub struct Ref<'a, T> {
    state: MutexGuard<'a, State<T>>,
}

shows! {
    [T] Signal<T>;
    [T, All: Has<T>] Receiver<T, All>;
    ['a, T] Ref<'a, T>;
}
