#[cfg(aktor_works)]
pub use super::work::task_kind as AktorTaskKind;
#[cfg(not(aktor_works))]
pub use kind as AktorTaskKind;

pub mod kind {
    /// Let the app schedule the task.
    #[derive(Clone, Copy, Debug)]
    pub struct Task;

    /// Give this task its own thread. In the browser it gets its own Web Worker.
    #[cfg(aktor_threads)]
    #[derive(Clone, Copy, Debug)]
    pub struct Thread;
}

use crate::{
    AktorAtStop, AktorIfItEnds, AktorOutput, AktorStopping, AktorWentError, quit::AktorStop,
};
use alloc::string::String;
use core::{
    convert::Infallible,
    future::{Ready, ready},
    marker::PhantomData,
};

/// Pass this to [`aktor_task`](crate::aktor_task) instead of a name to choose where and when it runs.
#[derive(Clone, Debug)]
pub struct AktorTaskSetup<Kind = AktorTaskKind::Task> {
    pub name: String,
    pub kind: Kind,
    pub stops: AktorStops,
    pub if_it_ends: AktorIfItEnds,
    pub at_stop: AktorAtStop,
}

/// When to request a stop. You can call `close_now()` with either option.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AktorStops {
    /// Request a stop when the owner closes or you drop the handle before `end` starts.
    WhenDropped,
    /// Dropping the handle does nothing. Closing the app or runner requests a stop.
    OnlyWithOwner,
}

/// The thread or task result passed to `end`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AktorWent<T = (), E = Infallible> {
    Done(T),
    /// `E` is your top error if you returned an `ErResult`.
    Failed(E, AktorReport),
    /// Cancelled. Returning `Ok` or `Err` in response to a stop counts as `Done` or `Failed`.
    Stopped,
    /// Couldn't start the thread or task. A closed owner rejects `MustStart` and `MustFinish` this way
    /// and returns `Stopped` for the others.
    NeverRan(AktorReport),
    /// A panic (message and location when known) or a task that couldn't finish,
    /// like a `MustFinish` future dropped at the deadline.
    Crashed(AktorReport),
    /// The owner stopped waiting, for example at the deadline or for a `CantStop` thread.
    /// Don't reopen the device yet.
    StillRunning(AktorReport),
}

/// The full text of a thread or task failure.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AktorReport {
    pub(crate) text: String,
    #[cfg(aktor_browser_threads)]
    pub(crate) worker: Option<AktorWorkerCrash>,
}

/// One Web Worker can take several tasks down with it.
#[derive(Clone)]
pub struct AktorWorkerCrash {
    pub id: u32,
    /// True for the task that panicked, false for the others and for traps without a known cause.
    pub panicked: bool,
    #[cfg(aktor_browser_threads)]
    pub(crate) app: usize,
    #[cfg(aktor_browser_threads)]
    pub(crate) crash: alloc::sync::Arc<crate::threads::Crash>,
    #[cfg(not(aktor_browser_threads))]
    never: Infallible,
}

impl AktorWorkerCrash {
    /// The name can be shared by several tasks. Check `panicked` to identify the one that failed.
    pub fn panicked_task(&self) -> Option<&str> {
        #[cfg(aktor_browser_threads)]
        return self.crash.panicked_task.as_deref();
        #[cfg(not(aktor_browser_threads))]
        match self.never {}
    }

    /// Take the report once per app, whichever task's `end` runs first.
    pub fn take_report(&self) -> Option<String> {
        #[cfg(aktor_browser_threads)]
        return self.crash.take_report(self.app);
        #[cfg(not(aktor_browser_threads))]
        match self.never {}
    }
}

impl PartialEq for AktorWorkerCrash {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id && self.panicked == other.panicked
    }
}
impl Eq for AktorWorkerCrash {}

shows! {
    [] AktorWorkerCrash (crash => id: crash.id, panicked: crash.panicked);
}

impl AktorReport {
    /// When a Web Worker crashes, every affected task gets its own error and shares the worker report.
    pub fn worker_crash(&self) -> Option<&AktorWorkerCrash> {
        #[cfg(aktor_browser_threads)]
        return self.worker.as_ref();
        #[cfg(not(aktor_browser_threads))]
        None
    }
}

impl From<String> for AktorReport {
    fn from(text: String) -> Self {
        Self {
            text,
            #[cfg(aktor_browser_threads)]
            worker: None,
        }
    }
}
impl From<&str> for AktorReport {
    fn from(text: &str) -> Self {
        String::from(text).into()
    }
}
impl From<AktorReport> for String {
    fn from(report: AktorReport) -> Self {
        report.text
    }
}
impl From<&AktorReport> for String {
    fn from(report: &AktorReport) -> Self {
        report.text.clone()
    }
}
impl core::ops::Deref for AktorReport {
    type Target = str;

    fn deref(&self) -> &str {
        &self.text
    }
}
impl core::fmt::Display for AktorReport {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.write_str(&self.text)
    }
}
impl er::er_internal::ErSaveInput for AktorReport {
    fn er_save_into(self, title: String) -> Option<er::ErSaved> {
        self.text.er_save_into(title)
    }
}

/// Result of [`AktorWorkHandle::close_now`](crate::AktorWorkHandle::close_now). Only `Yes` means the thread or task is gone.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[must_use = "check for `AktorGone::Yes` before reusing the thread's or task's resources"]
pub enum AktorGone {
    Yes,
    StillRunning,
}

/// Pass `AktorReturn` for `end` to get an [`AktorWork`](crate::AktorWork) with a handle and an answer.
/// Watch out for `let answer = aktor_task(..).answer;` with [`AktorStops::WhenDropped`].
/// That assignment drops the handle and requests a stop immediately.
#[derive(Debug)]
pub struct AktorReturn<T = (), E = Infallible>(pub AktorWent<T, E>);

/// Pass `AktorToApp` for `end` to send failures to the app and get an [`AktorWorkHandle`](crate::AktorWorkHandle).
#[derive(Debug)]
pub struct AktorToApp<T = (), E = Infallible>(pub AktorWent<T, E>);

impl<Kind> AktorTaskSetup<Kind> {
    /// Pick where to run with the same stop rules as passing just a name to `aktor_task`.
    pub fn new(name: impl Into<String>, kind: Kind) -> Self {
        Self {
            name: name.into(),
            kind,
            stops: AktorStops::OnlyWithOwner,
            if_it_ends: AktorIfItEnds::OwnerGoesOn,
            at_stop: AktorAtStop::CanBeCut,
        }
    }
}
impl From<String> for AktorTaskSetup {
    fn from(name: String) -> Self {
        Self::new(name, AktorTaskKind::Task)
    }
}
impl From<&str> for AktorTaskSetup {
    fn from(name: &str) -> Self {
        Self::new(name, AktorTaskKind::Task)
    }
}

impl<T, E> AktorWent<T, E> {
    /// `None` on `Done` or `Stopped`. [`StillRunning`](Self::StillRunning) has a report even on a `CantStop` thread.
    pub fn report(&self) -> Option<&str> {
        match self {
            Self::Failed(_, report)
            | Self::NeverRan(report)
            | Self::Crashed(report)
            | Self::StillRunning(report) => Some(report),
            Self::Done(_) | Self::Stopped => None,
        }
    }

    /// Like awaiting an [`AktorAnswer`](crate::AktorAnswer). For `Stopped` the report is just the stop message.
    pub fn into_result(self) -> Result<T, (AktorWentError<E>, String)> {
        let (error, report) = match self {
            Self::Done(value) => return Ok(value),
            Self::Stopped => return Err((AktorWentError::Stopped, AktorStop::TEXT.into())),
            Self::Failed(error, report) => (AktorWentError::Failed(error), report),
            Self::NeverRan(report) => (AktorWentError::NeverRan, report),
            Self::Crashed(report) => (AktorWentError::Crashed, report),
            Self::StillRunning(report) => (AktorWentError::StillRunning, report),
        };
        Err((error, report.text))
    }

    pub fn map<U>(self, done: impl FnOnce(T) -> U) -> AktorWent<U, E> {
        match self {
            Self::Done(value) => AktorWent::Done(done(value)),
            Self::Failed(error, report) => AktorWent::Failed(error, report),
            Self::Stopped => AktorWent::Stopped,
            Self::NeverRan(report) => AktorWent::NeverRan(report),
            Self::Crashed(report) => AktorWent::Crashed(report),
            Self::StillRunning(report) => AktorWent::StillRunning(report),
        }
    }
}

#[derive(Debug)]
pub struct Plain<Form>(PhantomData<Form>);
#[derive(Debug)]
pub struct Async;

#[diagnostic::on_unimplemented(
    message = "a task can't return `{Self}`",
    label = "return `()`, a `Result`, `AktorDone(value)` or a future that returns one of those"
)]
pub trait TaskResult<Mode> {
    #[cfg(aktor_threads)]
    const PLAIN: bool;
    type Output;
    type Future: Future<Output = Self::Output>;

    fn into_future(self) -> Self::Future;
}
impl<Out: AktorOutput<Form>, Form> TaskResult<Plain<Form>> for Out {
    #[cfg(aktor_threads)]
    const PLAIN: bool = true;
    type Output = Out;
    type Future = Ready<Out>;

    fn into_future(self) -> Self::Future {
        ready(self)
    }
}
impl<F: Future> TaskResult<Async> for F {
    #[cfg(aktor_threads)]
    const PLAIN: bool = false;
    type Output = F::Output;
    type Future = F;

    fn into_future(self) -> F {
        self
    }
}

#[diagnostic::on_unimplemented(
    message = "cannot start this task on `{Self}`",
    label = "pass the app or a runner that can run this kind of task"
)]
pub trait StartTask<Kind, Body, End, Signature> {
    type Started;

    #[track_caller]
    fn start_task(&self, setup: AktorTaskSetup<Kind>, body: Body, end: End) -> Self::Started;
}

/// Run a function or a future on the app's runtime. With a name, dropping the handle leaves it
/// running. Closing the owner requests a stop and can cut the task short.
/// Pass [`AktorTaskSetup`] to change this or ask for a thread of its own.
///
/// On desktop, any free worker can resume the task, so the future has to be `Send`.
/// To keep an `Rc` across an await, use `AktorTaskKind::Thread` and create the `Rc` there.
/// In the browser the task stays on the worker where it started, so it can keep JS objects.
///
/// Before cancelling a running future, aktor polls it once more so bells and [`aktor_latest`](crate::aktor_latest)
/// can return `Stopped`.
///
/// Pass [`AktorReturn`], [`AktorToApp`] or a function for `end`. A panic in the body gives [`AktorWent::Crashed`].
///
/// `end` runs once, normally in the same place after the future drops. Shutdown can run it early
/// on another thread with [`AktorWent::StillRunning`]. A worker trap skips destructors and the page runs `end`.
///
/// `spawn_blocking` can outlive `end`. With `TokioThread`, `close_now().await` can only return `AktorGone::Yes`
/// after those jobs finish. With `Tokio` and `TokioThreadOn` your runtime manages those jobs.
///
/// Don't hold a lock `end` needs. If the runtime or owner is closed or the thread can't start,
/// `end` can run before `aktor_task` returns.
#[track_caller]
pub fn aktor_task<Owner, Kind, Body, End, On, Mode, Form, R, Out, Left>(
    owner: &Owner,
    setup: impl Into<AktorTaskSetup<Kind>>,
    body: Body,
    end: End,
) -> Owner::Started
where
    Owner: StartTask<Kind, Body, End, (On, Mode, Form)> + ?Sized,
    Body: FnOnce(AktorStopping) -> R,
    R: TaskResult<Mode, Output = Out>,
    Out: AktorOutput<Form>,
    End: FnOnce(AktorWent<Out::Value, Out::Err>) -> Left,
{
    owner.start_task(setup.into(), body, end)
}
