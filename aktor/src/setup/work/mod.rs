#[cfg(aktor_browser_local)]
mod browser;
#[cfg(aktor_threads)]
mod call;
mod event_loop;
mod impls;
#[cfg(aktor_dedicated)]
mod native;
pub mod running;
#[cfg(aktor_browser_threads)]
mod threads;

pub mod task_kind;
use super::task_setup::{
    AktorGone, AktorReturn, AktorStops, AktorTaskSetup, AktorToApp, AktorWent,
};
pub use impls::aktor_open;
#[cfg(aktor_threads)]
pub use impls::{aktor_beside, aktor_blocking, aktor_thread};
#[cfg(aktor_dedicated)]
pub(crate) use native::NativeTask;
pub use task_kind::AktorTaskPlace;
#[cfg(aktor_browser_threads)]
pub(crate) use threads::ThreadErr;

use super::Exclusive;
use crate::message::LocalFuture;
#[cfg(any(aktor_threads, feature = "bevy"))]
use crate::owner_tasks::JobAnswer;
use crate::{
    AktorAtStop, AktorExecution, AktorIfItEnds, AktorStopping,
    group::{failures::FailureReport, shutdown::Timer},
    lock::Mutex,
    stopping::{SendCallback, StopFlag},
    types::output::ReturnedErr,
    work::{Work, WorkRules},
};
use alloc::{boxed::Box, string::String};
use core::{any::Any, convert::Infallible, sync::atomic::AtomicBool};
use std::sync::{Arc, Weak};

/// A dedicated thread for blocking code ([`aktor_thread`]).
#[cfg(aktor_threads)]
#[derive(Debug)]
pub struct AktorThreadSetup {
    pub name: String,
    pub kind: AktorThreadKind,
    pub stops: AktorStops,
    pub if_it_ends: AktorIfItEnds,
    pub at_stop: AktorAtStop,
}

#[cfg(aktor_threads)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AktorThreadKind {
    #[cfg(not(target_family = "wasm"))]
    Std,
    /// A Web Worker that shares its memory with the page.
    #[cfg(target_family = "wasm")]
    Browser,
}

/// You can drop the `WhenDropped` handle from [`AktorReturn`] to request a stop, then await the answer.
#[must_use = "keep the work to read the result, or use `AktorToApp` to report failures"]
#[derive(Debug)]
pub struct AktorWork<T = (), E = Infallible> {
    pub handle: AktorWorkHandle,
    pub answer: AktorAnswer<T, E>,
}

/// Dropping a [`AktorStops::WhenDropped`] handle requests a stop unless `end` already started.
///
/// If you passed `stop` to another task, use [`close_now`](Self::close_now) to signal it after `end`.
pub struct AktorWorkHandle {
    work: Arc<Work>,
}

/// Await the `Result` or use [`try_take`](Self::try_take) in a draw loop.
///
/// Dropping the answer doesn't stop the work. Aktor reports unread failures to the app's
/// `on_failure` unless the close report already includes them.
pub struct AktorAnswer<T = (), E = Infallible>(From<T, E>);

enum From<T, E> {
    Work(WorkAnswer<T, E>),
    #[cfg(any(aktor_threads, feature = "bevy"))]
    Job(JobAnswer<T, E>),
}

struct WorkAnswer<T, E> {
    answer: Arc<Answer<T, E>>,
    finished: Option<usize>,
    ready: Option<usize>,
    taken: bool,
}

pub struct AktorWorkClosed {
    work: Arc<Work>,
    waiting: Option<usize>,
    timer: Option<Exclusive<Timer>>,
}

struct Answer<T, E> {
    work: Arc<Work>,
    state: Mutex<ReplyState<T, E>>,
    ready: StopFlag<SendCallback>,
}

struct ReplyState<T, E> {
    went: Option<AktorWent<T, E>>,
    unreported: Option<FailureReport>,
}

#[cfg(not(target_family = "wasm"))]
type Value = Box<dyn Any + Send>;
#[cfg(target_family = "wasm")]
type Value = Box<dyn Any>;

type Returned = Result<Value, ReturnedErr<Value>>;

#[cfg(aktor_threads)]
type ThreadBody = Box<dyn FnOnce() -> Returned + Send>;
#[cfg(aktor_threads)]
type AsyncBody = Box<dyn FnOnce() -> LocalFuture<'static, Returned> + Send>;

type End = Box<dyn FnOnce(AktorWent<Value, Value>) + Send>;

#[diagnostic::on_unimplemented(
    message = "for `end` pass `AktorReturn`, `AktorToApp` or a function that accepts `AktorWent<T, E>` and returns `()`"
)]
pub trait AktorWorkEnd<T, E>: Sized {
    /// Return `End::Started` from a function that forwards `end`.
    type Started;

    #[doc(hidden)]
    fn prepare(
        handle: AktorWorkHandle,
        end: impl FnOnce(AktorWent<T, E>) -> Self + Send + 'static,
    ) -> (Self::Started, Finish);
}

pub struct Finish {
    end: End,
    route: Route,
}

enum Route {
    Callback,
    Report,
    Join(Weak<dyn ReplyCompletion>),
}

pub(crate) struct Ending {
    work: Arc<Work>,
    route: Route,
    end: Mutex<Option<End>>,
    body_reported: AtomicBool,
}

trait ReplyCompletion: Send + Sync {
    fn finish(&self, unreported: Option<FailureReport>);
}

type Launcher = Box<dyn FnOnce()>;

#[diagnostic::on_unimplemented(
    message = "a thread or a task can't belong to `{Self}`",
    label = "pass the app or a runner here",
    note = "without an app, create a runner with `AktorRunnerSetup::Alone`"
)]
pub trait AktorOwner {
    #[doc(hidden)]
    fn owner(&self) -> crate::AktorKillSwitch;
}
