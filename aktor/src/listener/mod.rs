mod impls;
#[cfg(all(test, aktor_dedicated))]
mod tests;

#[cfg(aktor_remote)]
#[doc(hidden)]
pub use crate::panic::{Caught, catch, panic_report};
#[cfg(aktor_remote)]
#[doc(hidden)]
pub use crate::report::Panicked;
#[cfg(aktor_remote)]
pub use crate::stopping::stop_budget;

#[cfg(aktor_dedicated)]
use crate::group::{ThreadLife, watch};
use crate::message::Message;
use crate::queue::HandleInner;
use core::marker::PhantomData;
#[cfg(aktor_dedicated)]
use er::*;
use std::sync::Arc;
#[cfg(aktor_dedicated)]
use std::thread;

pub struct Handle<S, Role = ()> {
    pub(crate) inner: Arc<HandleInner<Message>>,
    role: PhantomData<fn(S) -> (S, Role)>,
}

#[cfg(aktor_dedicated)]
pub(crate) struct Dedicated<S> {
    thread: OwnerThread<Option<S>>,
    finished: watch::Receiver<bool>,
}

#[cfg(aktor_dedicated)]
struct OwnerThread<T> {
    thread: Option<thread::JoinHandle<T>>,
    life: Option<ThreadLife>,
    reap: fn(thread::JoinHandle<T>, ThreadLife),
}
