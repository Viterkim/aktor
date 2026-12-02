mod impls;
#[cfg(test)]
mod tests;

use crate::message::Message;
use crate::queue::HandleInner;
use core::marker::PhantomData;
use er::*;
use std::{sync::Arc, thread};
use tokio::sync::watch;

pub struct Handle<S, Role = ()> {
    pub(crate) inner: Arc<HandleInner<Message<S>>>,
    role: PhantomData<fn() -> Role>,
}

pub(crate) struct Dedicated<S> {
    thread: OwnerThread<Option<S>>,
    finished: watch::Receiver<bool>,
}

#[cfg(not(target_family = "wasm"))]
type ThreadLife = crate::group::ThreadLife;
/// The browser group doesn't count threads, there's nothing to hold.
#[cfg(target_family = "wasm")]
struct ThreadLife;

/// An owner thread with its entry in the group's list of running threads. The entry stays
/// until the OS join returns, and that join waits for thread local destructors too.
struct OwnerThread<T> {
    thread: Option<thread::JoinHandle<T>>,
    life: Option<ThreadLife>,
    reap: fn(thread::JoinHandle<T>, ThreadLife),
}

#[derive(Er)]
pub(crate) enum DedicatedJoinError {
    Panic(String),
    MissingState,
    #[cfg(all(feature = "std_thread", not(target_family = "wasm")))]
    Reaper(std::io::Error),
    #[cfg(all(feature = "std_thread", not(target_family = "wasm")))]
    ReaperGone(tokio::sync::oneshot::error::RecvError),
    #[cfg(feature = "tokio")]
    Join(tokio::task::JoinError),
}
