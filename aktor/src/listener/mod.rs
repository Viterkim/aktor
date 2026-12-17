mod impls;
#[cfg(test)]
mod tests;

#[cfg(all(feature = "remote", unix, not(target_family = "wasm")))]
pub use crate::stopping::stop_budget;
pub(crate) use impls::dedicated::DedicatedJoinError;

use crate::message::Message;
use crate::queue::HandleInner;
use core::marker::PhantomData;
use er::*;
use std::{sync::Arc, thread};
use tokio::sync::watch;

pub struct Handle<S, Role = ()> {
    pub(crate) inner: Arc<HandleInner<Message>>,
    role: PhantomData<fn(S) -> (S, Role)>,
}

pub(crate) struct Dedicated<S> {
    thread: OwnerThread<Option<S>>,
    finished: watch::Receiver<bool>,
}

#[cfg(not(target_family = "wasm"))]
type ThreadLife = crate::group::ThreadLife;
#[cfg(target_family = "wasm")]
struct ThreadLife;

struct OwnerThread<T> {
    thread: Option<thread::JoinHandle<T>>,
    life: Option<ThreadLife>,
    reap: fn(thread::JoinHandle<T>, ThreadLife),
}
