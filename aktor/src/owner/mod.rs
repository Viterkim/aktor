#[cfg(aktor_browser_threads)]
mod browser;
mod dispatch;
mod impls;
mod last_word;
#[cfg(all(test, aktor_tokio))]
mod tests;
#[cfg(aktor_dedicated)]
mod thread;

#[cfg(aktor_browser_threads)]
pub(crate) use browser::{BrowserThreadErr, launch};
#[cfg(aktor_dedicated)]
pub(crate) use thread::{ThreadBackend, launch};

use crate::{
    AktorKillSwitch, AktorStartReason, AktorStuck,
    listener::Handle,
    lock::Mutex,
    message::Message,
    operation::hooks::CallHooks,
    owner_tasks::JobOwner,
    queue::HandleInner,
    serve::{self, Interval, Served, Started},
    setup::closures::{EndStep, StartStep, State},
};
use core::any::Any;
use er::*;
use std::sync::Arc;
use tokio::sync::oneshot;

pub struct Aktor<S, Role = ()> {
    pub(crate) handle: Handle<S, Role>,
    kill: AktorKillSwitch,
}

pub(crate) type ThreadStart = StartStep<serve::InitError>;
pub(crate) type ThreadEnd = Box<dyn FnOnce(State) -> EndStep + Send>;

pub(crate) struct ThreadSetup {
    pub name: String,
    pub capacity: usize,
    pub stuck: AktorStuck,
    pub start: Box<dyn FnOnce() -> ThreadStart + Send>,
    pub end: ThreadEnd,
    pub hooks: CallHooks<dyn Any>,
    pub intervals: Vec<Interval<Message>>,
}

pub(crate) struct Launched<E> {
    pub handle: Arc<HandleInner<Message>>,
    pub kill: AktorKillSwitch,
    pub owner: Arc<JobOwner>,
    pub started: oneshot::Receiver<ThreadStarted<E>>,
}

pub(crate) type ThreadStarted<E> = Result<Started, ErSharedTree<E>>;

#[derive(Er)]
pub(crate) struct LaunchErr {
    pub reason: AktorStartReason,
}

type LastWord = Arc<Mutex<Option<oneshot::Sender<Served>>>>;
