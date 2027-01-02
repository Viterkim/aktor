use super::{running::Running, *};
use crate::{
    AktorAt, AktorInstant, AktorKillSwitch, AktorOutput, AktorWentError,
    group::shutdown::timer_at,
    lock::{self, lock},
    panic::lines,
    quit::AktorStop,
    report::{Verdict, text},
    setup::{
        group::SharedSend,
        task_setup::{StartTask, TaskResult},
    },
    types::output::returned,
};
use core::{
    future::Future,
    panic::Location,
    pin::Pin,
    task::{Context, Poll, ready},
};
use er::*;
use std::rc::Rc;

type Opened<Ready, T, E> = Result<(AktorWork<T, E>, Ready), (AktorWentError<E>, String)>;

/// Start a thread or task and wait for `opened(value)`. Returns the work and the value together.
/// If startup fails first, you get the error even if a worker crash skipped destructors.
/// Returning successfully without calling `opened` counts as `AktorWentError::Crashed`.
#[track_caller]
pub fn aktor_open<Ready: Send + 'static, T, E: 'static>(
    start: impl FnOnce(Box<dyn FnOnce(Ready) + Send>) -> AktorWork<T, E>,
) -> impl Future<Output = Opened<Ready, T, E>> {
    let caller = Location::caller();
    let (send, mut opened) = tokio::sync::oneshot::channel();
    let work = start(Box::new(move |value| {
        let _ = send.send(value);
    }));

    async move {
        let ready = {
            let mut finished = core::pin::pin!(work.answer.finished());
            core::future::poll_fn(|cx| {
                // Checking `opened` first could miss a value sent just before the task finished.
                let completion = finished.as_mut().poll(cx);
                match Pin::new(&mut opened).poll(cx) {
                    Poll::Ready(Ok(value)) => Poll::Ready(Some(value)),
                    Poll::Ready(Err(_)) => Poll::Ready(None),
                    Poll::Pending => completion.map(|_| None),
                }
            })
            .await
        };

        if let Some(value) = ready {
            return Ok((work, value));
        }

        work.answer.await?;
        let missing = "the thread or task returned successfully without calling `opened`";
        Err(er_new!(AktorWentError::<E>::Crashed, missing)
            .er_at(caller)
            .er_split())
    }
}

/// Start a thread outside the app. Dropping the handle doesn't stop the thread. Aktor won't wait for the thread on exit.
/// With [`AktorToApp`] or a dropped answer, aktor reports errors to the first open app or stderr.
///
/// Use [`aktor_thread`] in an app or an [`AktorRunnerSetup::Alone`](crate::AktorRunnerSetup) runner for work that has to finish.
#[cfg(aktor_threads)]
#[track_caller]
pub fn aktor_beside<Out, Form, Left>(
    name: &str,
    body: impl FnOnce() -> Out + Send + 'static,
    end: impl FnOnce(AktorWent<Out::Value, Out::Err>) -> Left + Send + 'static,
) -> Left::Started
where
    Out: AktorOutput<Form, Value: Send + 'static, Err: Send + 'static>,
    Left: AktorWorkEnd<Out::Value, Out::Err>,
{
    #[cfg(not(target_family = "wasm"))]
    let kind = AktorExecution::StdThread;
    #[cfg(target_family = "wasm")]
    let kind = AktorExecution::BrowserThread;

    let work = Work::new(
        name.into(),
        kind,
        WorkRules {
            stops: AktorStops::OnlyWithOwner,
            if_it_ends: AktorIfItEnds::OwnerGoesOn,
            at_stop: AktorAtStop::CanBeCut,
            blind: false,
        },
        Location::caller(),
        None,
    );
    let thread = PendingWork { kill: None, work };
    let body: ThreadBody = Box::new(move || box_result(body()));

    #[cfg(not(target_family = "wasm"))]
    return thread.open(end, |running| native::thread(running, body));
    #[cfg(target_family = "wasm")]
    thread.open(end, |running| threads::thread(running, body))
}

/// Run blocking code on its own thread. Check `stop.is_stopping()` in your loop.
/// A stop wakes a thread waiting on a bell or [`aktor_latest`](crate::aktor_latest).
///
/// Pass [`AktorReturn`], [`AktorToApp`] or a function for `end`. A panic in the body gives [`AktorWent::Crashed`].
///
/// `end` runs once, normally on the same thread after the body drops. Shutdown can run it early
/// on another thread with [`AktorWent::StillRunning`]. A worker trap skips destructors and the page runs `end`.
///
/// Don't hold a lock `end` needs. If the owner is closed or the thread can't start,
/// `end` can run before `aktor_thread` returns.
#[cfg(aktor_threads)]
#[track_caller]
pub fn aktor_thread<Out, Form, Left>(
    owner: &(impl AktorOwner + ?Sized),
    setup: AktorThreadSetup,
    body: impl FnOnce(AktorStopping) -> Out + Send + 'static,
    end: impl FnOnce(AktorWent<Out::Value, Out::Err>) -> Left + Send + 'static,
) -> Left::Started
where
    Out: AktorOutput<Form, Value: Send + 'static, Err: Send + 'static>,
    Left: AktorWorkEnd<Out::Value, Out::Err>,
{
    let AktorThreadSetup {
        name,
        kind,
        stops,
        if_it_ends,
        at_stop,
    } = setup;
    let execution = match kind {
        #[cfg(not(target_family = "wasm"))]
        AktorThreadKind::Std => AktorExecution::StdThread,
        #[cfg(target_family = "wasm")]
        AktorThreadKind::Browser => AktorExecution::BrowserThread,
    };
    let thread = begin(
        owner.owner(),
        name,
        execution,
        WorkRules {
            stops,
            if_it_ends,
            at_stop,
            blind: false,
        },
    );

    let inside = thread.work.clone();
    let body = Box::new(move || box_result(body(AktorStopping::of(inside))));
    thread.open(end, |running| match kind {
        #[cfg(not(target_family = "wasm"))]
        AktorThreadKind::Std => native::thread(running, body),
        #[cfg(target_family = "wasm")]
        AktorThreadKind::Browser => threads::thread(running, body),
    })
}

/// Run one blocking function. Dropping the [`AktorAnswer`]
/// leaves it running and sends unread failures to the app.
///
/// `CanBeCut` and `CantStop` reuse workers. `MustStart` and `MustFinish` get their own
/// thread so a blocked worker can't keep the call from starting.
///
/// - `MustFinish` waits up to the shutdown deadline. Use it for a save.
/// - At shutdown `CanBeCut` and `CantStop` skip queued work and return `AktorWentError::StillRunning` for a call in progress.
/// - `MustStart` waits for the call to start. The call can keep running after shutdown. A closed owner can refuse the call.
///
/// [`AktorAnswer::stop`] can't interrupt a blocking read. You can await the result as long as the owner stays open.
///
/// Use [`aktor_thread`] for a `stop` argument or [`aktor_beside`] to run without an app.
#[cfg(aktor_threads)]
#[track_caller]
pub fn aktor_blocking<Out, Form>(
    owner: &(impl AktorOwner + ?Sized),
    name: &str,
    at_stop: AktorAtStop,
    body: impl FnOnce() -> Out + Send + 'static,
) -> AktorAnswer<Out::Value, Out::Err>
where
    Out: AktorOutput<Form, Value: Send + 'static, Err: Send + 'static>,
{
    #[cfg(not(target_family = "wasm"))]
    let kind = AktorExecution::Task;
    #[cfg(target_family = "wasm")]
    let kind = AktorExecution::BrowserShared;

    let task = begin(
        owner.owner(),
        name.into(),
        plain_execution(kind, at_stop),
        WorkRules {
            stops: AktorStops::OnlyWithOwner,
            if_it_ends: AktorIfItEnds::OwnerGoesOn,
            at_stop,
            blind: true,
        },
    );
    let body: ThreadBody = Box::new(move || box_result(body()));

    let work = task.open(AktorReturn, |running| managed(running, body));
    work.answer
}

#[cfg(aktor_threads)]
fn plain_execution(kind: AktorExecution, at_stop: AktorAtStop) -> AktorExecution {
    if matches!(at_stop, AktorAtStop::MustStart | AktorAtStop::MustFinish) {
        return match kind {
            AktorExecution::Task => AktorExecution::StdThread,
            AktorExecution::BrowserShared => AktorExecution::BrowserThread,
            other => other,
        };
    }
    kind
}

#[cfg(aktor_threads)]
pub(super) fn managed(running: Running, body: ThreadBody) -> Launcher {
    running.work().block();

    #[cfg(aktor_dedicated)]
    if running.work().kind == AktorExecution::StdThread {
        native::dedicated(running, body)
    } else {
        native::pooled(running, Box::pin(async move { body() }))
    }

    #[cfg(aktor_browser_threads)]
    if running.work().kind == AktorExecution::BrowserThread {
        threads::thread(running, body)
    } else {
        threads::pooled_async(running, Box::new(move || Box::pin(async move { body() })))
    }
}

impl<Owner, Kind, Body, R, Out, Form, Left, Mode, End>
    StartTask<Kind, Body, End, (crate::AktorGroup, Mode, Form)> for Owner
where
    Owner: AktorOwner + ?Sized,
    Body: FnOnce(AktorStopping) -> R,
    R: TaskResult<Mode, Output = Out>,
    Out: AktorOutput<Form>,
    Kind: AktorTaskPlace<Body, R, Out, Form, Mode>,
    End: FnOnce(AktorWent<Out::Value, Out::Err>) -> Left + Send + 'static,
    Left: AktorWorkEnd<Out::Value, Out::Err>,
{
    type Started = Left::Started;

    fn start_task(&self, setup: AktorTaskSetup<Kind>, body: Body, end: End) -> Self::Started {
        let AktorTaskSetup {
            name,
            kind,
            stops,
            if_it_ends,
            at_stop,
        } = setup;
        let execution = Kind::EXECUTION;
        #[cfg(aktor_threads)]
        let execution = if R::PLAIN {
            plain_execution(execution, at_stop)
        } else {
            execution
        };

        let task = begin(
            self.owner(),
            name,
            execution,
            WorkRules {
                stops,
                if_it_ends,
                at_stop,
                blind: false,
            },
        );

        task.open(end, |running| kind.launcher(running, body))
    }
}

#[cfg(aktor_threads)]
pub fn local_body<Fut, Out, Form>(
    work: Arc<Work>,
    body: impl FnOnce(AktorStopping) -> Fut + Send + 'static,
) -> AsyncBody
where
    Fut: Future<Output = Out> + 'static,
    Out: AktorOutput<Form, Value: Send + 'static, Err: Send + 'static>,
{
    Box::new(move || Box::pin(async move { box_result(body(AktorStopping::of(work)).await) }))
}

pub fn box_result<Out, Form>(out: Out) -> Returned
where
    Out: AktorOutput<Form, Value: SharedSend + 'static, Err: SharedSend + 'static>,
{
    match returned(out) {
        Ok(value) => Ok(Box::new(value)),
        Err(failed) => Err(ReturnedErr {
            error: Box::new(failed.error),
            report: failed.report,
            only_stops: failed.only_stops,
        }),
    }
}

struct PendingWork {
    kill: Option<AktorKillSwitch>,
    work: Arc<Work>,
}

#[track_caller]
fn begin(
    owner: AktorKillSwitch,
    name: String,
    kind: AktorExecution,
    rules: WorkRules,
) -> PendingWork {
    let kill = owner.new_member();
    PendingWork {
        work: Work::new(name, kind, rules, Location::caller(), Some(&kill)),
        kill: Some(kill),
    }
}
impl PendingWork {
    fn open<T, E, Left: AktorWorkEnd<T, E>>(
        self,
        end: impl FnOnce(AktorWent<T, E>) -> Left + Send + 'static,
        launcher: impl FnOnce(Running) -> Launcher,
    ) -> Left::Started {
        let Self { kill, work } = self;
        let (started, finish) = Left::prepare(AktorWorkHandle { work: work.clone() }, end);

        // Register before `attach_work` so the page can run `end` if this worker traps.
        let launch = launcher(Running::new(work.clone(), finish));

        if kill.as_ref().is_some_and(|kill| !kill.attach_work(&work)) {
            work.reject_start();
        }
        #[cfg(aktor_browser_threads)]
        match work.stops {
            AktorStops::WhenDropped => crate::threads::track_start(&work),
            AktorStops::OnlyWithOwner => {}
        }

        // Even after `reject_start` we need `launch` to run `end`.
        launch();
        started
    }
}

impl<T: AktorOwner + ?Sized> AktorOwner for &T {
    fn owner(&self) -> AktorKillSwitch {
        (**self).owner()
    }
}
impl<T: AktorOwner + ?Sized> AktorOwner for Arc<T> {
    fn owner(&self) -> AktorKillSwitch {
        (**self).owner()
    }
}
impl<T: AktorOwner + ?Sized> AktorOwner for Rc<T> {
    fn owner(&self) -> AktorKillSwitch {
        (**self).owner()
    }
}

impl AktorWent<Value, Value> {
    fn typed<T: 'static, E: 'static>(self) -> AktorWent<T, E> {
        match self {
            Self::Done(value) => AktorWent::Done(downcast(value)),
            Self::Failed(error, report) => AktorWent::Failed(downcast(error), report),
            Self::Stopped => AktorWent::Stopped,
            Self::NeverRan(report) => AktorWent::NeverRan(report),
            Self::Crashed(report) => AktorWent::Crashed(report),
            Self::StillRunning(report) => AktorWent::StillRunning(report),
        }
    }
}

fn downcast<T: 'static>(value: Value) -> T {
    match value.downcast() {
        Ok(value) => *value,
        Err(_) => crate::message::consumed(),
    }
}

impl<T: 'static, E: 'static> AktorWorkEnd<T, E> for () {
    type Started = AktorWorkHandle;

    fn prepare(
        handle: AktorWorkHandle,
        end: impl FnOnce(AktorWent<T, E>) + Send + 'static,
    ) -> (Self::Started, Finish) {
        let finish = Finish {
            end: Box::new(move |went| end(went.typed())),
            route: Route::Callback,
        };

        (handle, finish)
    }
}
impl<T: 'static, E: 'static> AktorWorkEnd<T, E> for AktorToApp<T, E> {
    type Started = AktorWorkHandle;

    fn prepare(
        handle: AktorWorkHandle,
        end: impl FnOnce(AktorWent<T, E>) -> Self + Send + 'static,
    ) -> (Self::Started, Finish) {
        let finish = Finish {
            end: Box::new(move |went| drop(end(went.typed()))),
            route: Route::Report,
        };

        (handle, finish)
    }
}
impl<T: Send + 'static, E: Send + 'static> AktorWorkEnd<T, E> for AktorReturn<T, E> {
    type Started = AktorWork<T, E>;

    fn prepare(
        handle: AktorWorkHandle,
        end: impl FnOnce(AktorWent<T, E>) -> Self + Send + 'static,
    ) -> (Self::Started, Finish) {
        let answer = Arc::new(Answer {
            work: handle.work.clone(),
            state: lock::new(ReplyState {
                went: None,
                unreported: None,
            }),
            ready: StopFlag::default(),
        });

        let sender = Arc::downgrade(&answer);
        let receiver = sender.clone();
        let answer = AktorAnswer(From::Work(WorkAnswer {
            answer,
            finished: None,
            ready: None,
            taken: false,
        }));

        let finish = Finish {
            end: Box::new(move |went| {
                let AktorReturn(went) = end(went.typed());
                if let Some(answer) = sender.upgrade() {
                    lock(&answer.state).went = Some(went);
                }
            }),
            route: Route::Join(receiver),
        };

        (AktorWork { handle, answer }, finish)
    }
}

impl AktorWorkHandle {
    /// Returns `None` after the join. You can check on a stuck thread past the shutdown deadline.
    pub fn running(&self) -> Option<crate::AktorRunning> {
        self.work.running()
    }

    /// True when the thread or task has stopped or the owner stopped waiting. Before reusing a device check
    /// for `AktorGone::Yes` from `close_now().await`. See [`aktor_open`] for waiting on startup.
    pub fn is_finished(&self) -> bool {
        self.work.is_finished()
    }

    /// Request a stop immediately. Await `close_now()` for `AktorGone::Yes` after the join or `StillRunning` at the deadline.
    /// Doesn't wait for a `CantStop` body.
    pub fn close_now(&self) -> AktorWorkClosed {
        self.work.request_stop();

        AktorWorkClosed {
            work: self.work.clone(),
            waiting: None,
            timer: None,
        }
    }

    /// Wait without requesting a stop. Returns when the work finishes or its owner stops waiting.
    pub fn wait_until_closed(&self) -> impl Future<Output = ()> + use<> {
        let work = self.work.clone();
        async move { work.finished.stopped().await }
    }
}
impl Drop for AktorWorkHandle {
    fn drop(&mut self) {
        let work = &self.work;

        match work.stops {
            AktorStops::WhenDropped if !work.end_started() => work.request_stop(),
            AktorStops::WhenDropped | AktorStops::OnlyWithOwner => {}
        }
    }
}

impl Future for AktorWorkClosed {
    type Output = AktorGone;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<AktorGone> {
        let this = &mut *self;

        if this.work.finished.listen(&mut this.waiting, cx).is_ready() {
            return Poll::Ready(if this.work.is_joined() {
                AktorGone::Yes
            } else {
                AktorGone::StillRunning
            });
        }

        if this.work.cant_wait() {
            return Poll::Ready(AktorGone::StillRunning);
        }
        let Some(deadline) = this.work.deadline() else {
            return Poll::Pending;
        };
        if deadline > AktorInstant::now() {
            let timer = this
                .timer
                .get_or_insert_with(|| Exclusive::new(timer_at(deadline)));
            ready!(Pin::new(timer).poll(cx));
        }
        Poll::Ready(AktorGone::StillRunning)
    }
}
impl Drop for AktorWorkClosed {
    fn drop(&mut self) {
        self.work.finished.forget(self.waiting);
    }
}

impl<T, E> AktorAnswer<T, E> {
    #[cfg(any(aktor_threads, feature = "bevy"))]
    pub(crate) fn job(job: JobAnswer<T, E>) -> Self {
        Self(From::Job(job))
    }

    /// True once the answer is ready, even for `StillRunning`. Reading the answer doesn't reset this flag.
    pub fn is_finished(&self) -> bool {
        match &self.0 {
            From::Work(work) => work.is_finished(),
            #[cfg(any(aktor_threads, feature = "bevy"))]
            From::Job(job) => job.is_finished(),
        }
    }

    /// Wait without taking the answer. Call [`try_take`](Self::try_take) to read it.
    pub async fn finished(&self) {
        match &self.0 {
            From::Work(work) => work.finished().await,
            #[cfg(any(aktor_threads, feature = "bevy"))]
            From::Job(job) => job.finished().await,
        }
    }

    pub fn poll_finished(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        match &mut self.0 {
            From::Work(work) => work.poll_finished(cx),
            #[cfg(any(aktor_threads, feature = "bevy"))]
            From::Job(job) => job.poll_finished(cx),
        }
    }

    /// Still available after taking the answer.
    pub fn worker_crash(&self) -> Option<&crate::AktorWorkerCrash> {
        #[cfg(aktor_browser_threads)]
        if let From::Work(work) = &self.0 {
            return work.answer.work.worker_crash.get();
        }
        None
    }

    /// Request a stop for the thread, task or job. This signals `stop` even after `end`, when dropping
    /// a [`WhenDropped`](AktorStops::WhenDropped) handle has no effect. A blocking call has to return on its own.
    ///
    /// An actor drops the job without another poll. Await the answer to tell whether it finished,
    /// was dropped (`Stopped`) or was stuck at the shutdown deadline (`StillRunning`).
    pub fn stop(&self) {
        match &self.0 {
            From::Work(work) => work.answer.work.request_stop(),
            #[cfg(any(aktor_threads, feature = "bevy"))]
            From::Job(job) => job.stop(),
        }
    }
}
impl<T, E: 'static> AktorAnswer<T, E> {
    /// Returns `None` before the answer is ready and after you take it.
    pub fn try_take(&mut self) -> Option<Result<T, (AktorWentError<E>, String)>> {
        match &mut self.0 {
            From::Work(work) => work.try_take(),
            #[cfg(any(aktor_threads, feature = "bevy"))]
            From::Job(job) => job.try_take(),
        }
    }
}
impl<T, E: 'static> Future for AktorAnswer<T, E> {
    type Output = Result<T, (AktorWentError<E>, String)>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        ready!(self.poll_finished(cx));
        Poll::Ready(
            self.try_take()
                .unwrap_or_else(|| crate::message::consumed()),
        )
    }
}

impl<T, E> WorkAnswer<T, E> {
    fn is_finished(&self) -> bool {
        self.answer.work.is_finished() && self.answer.ready.is_stopping()
    }

    async fn finished(&self) {
        self.answer.work.finished.stopped().await;
        self.answer.ready.stopped().await;
    }

    fn poll_finished(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        ready!(self.answer.work.finished.listen(&mut self.finished, cx));
        self.answer.ready.listen(&mut self.ready, cx)
    }

    fn try_take(&mut self) -> Option<Result<T, (AktorWentError<E>, String)>> {
        if self.taken || !self.is_finished() {
            return None;
        }

        self.taken = true;
        let (went, unreported) = {
            let mut state = lock(&self.answer.state);
            (state.went.take(), state.unreported.take())
        };
        drop(unreported);

        let work = &self.answer.work;
        Some(match went {
            Some(AktorWent::Stopped) => {
                let stopped = er_new!(work.source(AktorAt::Body), AktorStop).er_at(work.caller);
                Err((AktorWentError::Stopped, text(stopped.er_snapshot())))
            }
            Some(went) => went.into_result(),
            None => Err((AktorWentError::Crashed, work.report())),
        })
    }
}
impl<T, E> Drop for WorkAnswer<T, E> {
    fn drop(&mut self) {
        self.answer.work.finished.forget(self.finished);
        self.answer.ready.forget(self.ready);
    }
}

impl<T: Send, E: Send> ReplyCompletion for Answer<T, E> {
    fn finish(&self, unreported: Option<FailureReport>) {
        lock(&self.state).unreported = unreported;
        self.ready.raise(crate::waker::report_waker_panic);
    }
}
impl<T, E> Drop for Answer<T, E> {
    fn drop(&mut self) {
        let state = self.state.get_mut();
        if let Some(report) = state.unreported.take() {
            self.work.report_unread(report);
        }
        drop_result(&self.work, state.went.take());
    }
}

pub fn drop_result<T>(work: &Work, value: T) {
    if let Err(panics) = crate::panic::drop_error(value) {
        work.report_to_app(work.failure_report((Verdict::panicked(&panics), lines(&panics))));
    }
}

shows! {
    [] Finish;
    [] AktorWorkHandle (handle => name: handle.work.name);
    [T, E] AktorAnswer<T, E> (answer => finished: answer.is_finished());
    [] AktorWorkClosed (closed => name: closed.work.name);
}
