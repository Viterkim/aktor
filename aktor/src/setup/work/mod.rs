#[cfg(aktor_browser_local)]
mod browser;
#[cfg(aktor_threads)]
mod call;
#[cfg(any(aktor_tokio, aktor_browser_local))]
mod event_loop;
mod impls;
#[cfg(aktor_dedicated)]
mod native;
pub mod running;
pub use impls::aktor_open;
#[cfg(aktor_browser_threads)]
mod threads;

#[cfg(aktor_browser_local)]
pub use impls::aktor_task_local;
#[cfg(aktor_threads)]
pub use impls::{aktor_beside, aktor_blocking, aktor_thread};
#[cfg(any(aktor_tokio, aktor_browser_threads))]
pub use impls::{aktor_task, aktor_thread_async};
#[cfg(aktor_browser_threads)]
pub(crate) use threads::ThreadErr;

use super::Exclusive;
#[cfg(any(aktor_tokio, aktor_browser_local))]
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

/// A dedicated thread for async code ([`aktor_thread_async`]).
#[cfg(any(aktor_tokio, aktor_browser_threads))]
#[derive(Debug)]
pub struct AktorThreadAsyncSetup {
    pub name: String,
    pub kind: AktorThreadAsyncKind,
    pub stops: AktorStops,
    pub if_it_ends: AktorIfItEnds,
    pub at_stop: AktorAtStop,
}

#[cfg(any(aktor_tokio, aktor_browser_threads))]
#[derive(Clone, Debug)]
pub enum AktorThreadAsyncKind {
    /// A new Tokio runtime for this thread.
    #[cfg(not(target_family = "wasm"))]
    Tokio,
    /// Share your runtime for sockets and timers. Cheaper with dozens of threads.
    #[cfg(not(target_family = "wasm"))]
    TokioOn(tokio::runtime::Handle),
    /// A Web Worker that shares its memory with the page.
    #[cfg(target_family = "wasm")]
    Browser,
}

/// Async code on a shared thread ([`aktor_task`]).
#[cfg(any(aktor_tokio, aktor_browser_threads))]
#[derive(Debug)]
pub struct AktorTaskSetup {
    pub name: String,
    pub kind: AktorTaskKind,
    pub stops: AktorStops,
    pub if_it_ends: AktorIfItEnds,
    pub at_stop: AktorAtStop,
}

#[cfg(any(aktor_tokio, aktor_browser_threads))]
#[derive(Clone, Debug)]
pub enum AktorTaskKind {
    /// Usually `Handle::current()`.
    #[cfg(not(target_family = "wasm"))]
    Tokio(tokio::runtime::Handle),
    /// Share up to `workers` Web Workers in this app (try 4). Each task stays on one worker.
    /// A trap kills every task running there.
    ///
    /// After a panic aktor prefers other workers for new tasks and closes this one when it's idle.
    /// A failed `import()` stays failed for every task on the same worker.
    #[cfg(target_family = "wasm")]
    BrowserShared { workers: usize },
}

/// Async code on the current thread ([`aktor_task_local`]).
#[cfg(aktor_browser_local)]
#[derive(Debug)]
pub struct AktorTaskLocalSetup {
    pub name: String,
    pub kind: AktorTaskLocalKind,
    pub stops: AktorStops,
    pub if_it_ends: AktorIfItEnds,
    pub at_stop: AktorAtStop,
}

#[cfg(aktor_browser_local)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AktorTaskLocalKind {
    /// The event loop of the page or the worker you're on.
    Browser,
}

/// You can call `close_now()` with either option.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AktorStops {
    /// Request a stop when you drop the handle or the owner closes.
    WhenDropped,
    /// Dropping the handle does nothing. Closing the app or runner requests a stop.
    OnlyWithOwner,
}

/// What `end` receives. The `String` is the full report.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AktorWent<T = (), E = Infallible> {
    Done(T),
    /// `E` is your top error if you returned an `ErResult`.
    Failed(E, String),
    /// Cancelled. Returning `Ok` or `Err` in response to a stop counts as `Done` or `Failed`.
    Stopped,
    /// Couldn't start the thread or task. A closed owner rejects `MustStart` and `MustFinish` this way
    /// and returns `Stopped` for the others.
    NeverRan(String),
    /// A panic (message and location when known) or a task that couldn't finish,
    /// like a `MustFinish` future dropped at the deadline.
    Crashed(String),
    /// Shutdown stopped waiting, e.g. at the deadline or on a `CantStop` thread. Don't reopen the device yet.
    StillRunning(String),
}

/// Result of [`AktorWorkHandle::close_now`]. Only `Yes` means the thread or task is gone.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[must_use = "it can still be running, `StillRunning` says so"]
pub enum AktorGone {
    Yes,
    StillRunning,
}

/// Pass this for `end` to get an [`AktorWork`] with a handle and an answer.
/// Watch out for `let answer = aktor_thread(..).answer;` with [`AktorStops::WhenDropped`].
/// That drops the handle and asks the thread to stop right away.
#[derive(Debug)]
pub struct AktorReturn<T = (), E = Infallible>(pub AktorWent<T, E>);

/// Pass this for `end` to send failures to the app. Returns an [`AktorWorkHandle`].
#[derive(Debug)]
pub struct AktorToApp<T = (), E = Infallible>(pub AktorWent<T, E>);

/// You can drop the `WhenDropped` handle from [`AktorReturn`] to request a stop, then await the answer.
#[must_use = "keep the work to read its result, or pass AktorToApp to tell the app"]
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
/// Dropping the answer doesn't stop the work. Unread failures go to the app's `on_failure`
/// unless they're already in the close report.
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
#[cfg(any(aktor_tokio, aktor_browser_threads))]
type AsyncBody = Box<dyn FnOnce() -> LocalFuture<'static, Returned> + Send>;

type End = Box<dyn FnOnce(AktorWent<Value, Value>) + Send>;

#[diagnostic::on_unimplemented(
    message = "a thread or task ends with AktorReturn, AktorToApp or a function that takes AktorWent and returns ()"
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
    note = "in a `start` that's the `&app` or `&runner` it gets",
    note = "without an app you get a runner of its own from `aktor_own_runner`"
)]
pub trait AktorOwner {
    #[doc(hidden)]
    fn owner(&self) -> crate::AktorKillSwitch;
}
