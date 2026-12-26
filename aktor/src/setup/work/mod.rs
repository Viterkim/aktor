#[cfg(aktor_threads)]
mod beside;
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
#[cfg(aktor_browser_threads)]
mod threads;

#[cfg(aktor_threads)]
pub use beside::aktor_beside;
#[cfg(aktor_browser_local)]
pub use impls::aktor_task_local;
#[cfg(aktor_threads)]
pub use impls::aktor_thread;
#[cfg(any(aktor_tokio, aktor_browser_threads))]
pub use impls::{aktor_task, aktor_thread_async};
#[cfg(aktor_browser_threads)]
pub(crate) use threads::ThreadErr;

use super::Exclusive;
#[cfg(any(aktor_tokio, aktor_browser_local))]
use crate::message::LocalFuture;
use crate::{
    AktorAtStop, AktorExecution, AktorStopping,
    group::shutdown::Timer,
    lock::Mutex,
    stopping::{SendCallback, StopFlag},
    work::Work,
};
use alloc::{boxed::Box, string::String};
use core::{any::Any, convert::Infallible, sync::atomic::AtomicBool};
use std::sync::Arc;

/// For [`aktor_thread`], plain code with a thread for itself.
#[cfg(aktor_threads)]
#[derive(Debug)]
pub struct AktorThreadSetup {
    pub name: String,
    pub kind: AktorThreadKind,
    pub life: AktorLife,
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

/// For [`aktor_thread_async`], async code with a thread for itself.
#[cfg(any(aktor_tokio, aktor_browser_threads))]
#[derive(Debug)]
pub struct AktorThreadAsyncSetup {
    pub name: String,
    pub kind: AktorThreadAsyncKind,
    pub life: AktorLife,
    pub at_stop: AktorAtStop,
}

#[cfg(any(aktor_tokio, aktor_browser_threads))]
#[derive(Clone, Debug)]
pub enum AktorThreadAsyncKind {
    /// It has a tokio runtime of its own.
    #[cfg(not(target_family = "wasm"))]
    Tokio,
    /// It blocks on your runtime, so its sockets and timers are yours. With dozens of threads that's cheaper.
    #[cfg(not(target_family = "wasm"))]
    TokioOn(tokio::runtime::Handle),
    /// A Web Worker that shares its memory with the page.
    #[cfg(target_family = "wasm")]
    Browser,
}

/// For [`aktor_task`], async code that shares its threads with others.
#[cfg(any(aktor_tokio, aktor_browser_threads))]
#[derive(Debug)]
pub struct AktorTaskSetup {
    pub name: String,
    pub kind: AktorTaskKind,
    pub life: AktorLife,
    pub at_stop: AktorAtStop,
}

#[cfg(any(aktor_tokio, aktor_browser_threads))]
#[derive(Clone, Debug)]
pub enum AktorTaskKind {
    /// Mostly that's `Handle::current()`.
    #[cfg(not(target_family = "wasm"))]
    Tokio(tokio::runtime::Handle),
    /// Your app has up to this many workers for its tasks, 4 is a good number. A task stays on the worker it got, and
    /// when that worker crashes they all go down with it.
    ///
    /// After a panic new tasks go to the other workers, and that one leaves when the tasks on it are done. An
    /// `import()` that failed stays failed for every task on that worker.
    #[cfg(target_family = "wasm")]
    BrowserShared { workers: usize },
}

/// For [`aktor_task_local`], async code on the thread you're on.
#[cfg(aktor_browser_local)]
#[derive(Debug)]
pub struct AktorTaskLocalSetup {
    pub name: String,
    pub kind: AktorTaskLocalKind,
    pub life: AktorLife,
    pub at_stop: AktorAtStop,
}

#[cfg(aktor_browser_local)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AktorTaskLocalKind {
    /// The event loop of the page or the worker you're on.
    Browser,
}

/// Who stops it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AktorLife {
    /// Dropping the handle stops it.
    UntilDropped,
    /// It runs until it's done, or its app or runner closes.
    UntilDone,
    /// When it's over its app or runner closes too, cleanly when it went well.
    EndsOwner,
    /// Its app or runner can't do without it. When it's over before one of them was asked to stop that's a failure,
    /// also when it went well.
    OwnerNeedsIt,
}

/// How it went, what your `end` gets. The `String` is the whole report.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AktorWent<T = (), E = Infallible> {
    /// What the body returned, also when that was after a stop.
    Done(T),
    /// The body's own error. From an `ErResult` that's only the top one, the `String` has everything under it.
    Failed(E, String),
    Stopped,
    /// It didn't get a thread, or it's a `MustFinish` and its app or runner was closed already. Everybody else is
    /// `Stopped` then.
    NeverRan(String),
    /// It panicked, the line and the text are in here. Also async code with `MustFinish` that got dropped when the
    /// grace was over.
    Crashed(String),
    /// Its app or runner closes and the body still runs, like a `CantStop` that sits in a read or anybody who hangs
    /// over the grace. What the body held is still taken, so don't open the same device again.
    StillRunning(String),
}

/// Whether anything of it still runs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[must_use = "it can still be running, `StillRunning` says so"]
pub enum AktorGone {
    Yes,
    StillRunning,
}

/// A thread or a task you started. With [`AktorLife::UntilDropped`] dropping it stops the body.
///
/// When the body is done and gave its `stop` to somebody else, only [`close_now`](Self::close_now) still stops that
/// one.
pub struct AktorWorkHandle<Left = ()> {
    answer: Arc<Answer<Left>>,
}

/// What `end` returned. It comes when nothing of it runs anymore.
pub struct AktorWorkReply<Left> {
    answer: Option<Arc<Answer<Left>>>,
    closed: AktorWorkClosed,
    told: Option<usize>,
}

pub struct AktorWorkClosed {
    work: Arc<Work>,
    waiting: Option<usize>,
    patience: Patience,
}

enum Patience {
    Endless,
    UntilGrace(Option<Exclusive<Timer>>),
}

struct Answer<Left> {
    work: Arc<Work>,
    given: Mutex<Given<Left>>,
    told: StopFlag<SendCallback>,
}

struct Given<Left> {
    left: Option<Left>,
    quit: bool,
}

#[cfg(not(target_family = "wasm"))]
type Value = Box<dyn Any + Send>;
#[cfg(target_family = "wasm")]
type Value = Box<dyn Any>;

type Returned = Result<Value, (Value, String)>;

#[cfg(aktor_threads)]
type ThreadBody = Box<dyn FnOnce() -> Returned + Send>;
#[cfg(any(aktor_tokio, aktor_browser_threads))]
type AsyncBody = Box<dyn FnOnce() -> LocalFuture<'static, Returned> + Send>;

type End = Box<dyn FnOnce(AktorWent<Value, Value>) + Send>;

/// The body, the close and a trap can all want to run `end`. Whoever takes it out runs it, so it only runs once.
struct Ending {
    work: Arc<Work>,
    answer: Arc<dyn Answers>,
    end: Mutex<Option<End>>,
    body_reported: AtomicBool,
    hands_on: bool,
}

trait Answers: Send + Sync {
    fn quits(&self, quit: bool);

    fn told(&self) -> &StopFlag<SendCallback>;
}

/// Also called for a work that's stopped already, because its `end` still has to run.
type Launcher = Box<dyn FnOnce()>;

#[diagnostic::on_unimplemented(
    message = "the body of a thread or a task can't return `{Self}`",
    label = "the body has to return nothing or a `Result`",
    note = "an async body goes in `aktor_thread_async` or `aktor_task`",
    note = "for a value from code that can't fail return `AktorDone(value)`, a `Result` goes without it"
)]
pub trait AktorWorkOutput<Form> {
    type Value;
    type Err;

    #[doc(hidden)]
    fn into_went(self) -> Result<Self::Value, (Self::Err, String)>;
}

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
