use super::mailbox::{Incoming, Next};
use super::*;
#[cfg(not(feature = "std"))]
use crate::local::turn::poll_turn;
use crate::types::output::returned;
use crate::{
    AktorCleanupFailure, AktorNext, AktorOutput, AktorPhase, OwnerExit,
    message::consumed,
    report::{EndTimeout, SHUTDOWN_CUT, STOPPED_BEFORE_DRAINING},
    setup::closures::{AktorEndCall, EndStep, StartStep, State, cleanup, end_step, start_step},
    waker::StoredWaker,
};
#[cfg(feature = "std")]
use crate::{
    local::panic::{Panics, Reported},
    panic::panics_in,
    turn::{Turn, poll_turn},
    waker::Quiet,
};
use core::{
    any::Any,
    future::poll_fn,
    ops::AsyncFnOnce,
    pin::{Pin, pin},
    task::{Context, ready},
};

#[cfg(feature = "std")]
const DROPPED_CALL: &str = "runner dropped a call without running it";

pub struct AktorInbox<'a, S> {
    pub state: &'a mut S,
    calls: Inbox<'a>,
}
impl<S: 'static> AktorInbox<'_, S> {
    pub async fn next(&mut self) -> Option<AktorCustomCall<'_, S>> {
        let call = self.calls.next(self.state).await?;

        Some(AktorCustomCall {
            operation: call.message.operation(),
            call,
            state: PhantomData,
        })
    }
}

pub(crate) struct Inbox<'a> {
    hooks: &'a mut hooks::CallHooks<dyn Any>,
    inner: Rc<Shared>,
    remaining: u8,
    batch: u8,
    #[cfg(aktor_cross_core)]
    cursor: usize,
    progress: &'a InboxProgress,
    wake: Option<Rc<StoredWaker>>,
    turns: hooks::LocalTurns,
    #[cfg(aktor_browser_local)]
    page: bool,
}
impl Inbox<'_> {
    async fn next<'s>(&'s mut self, state: &'s mut dyn Any) -> Option<Admitted<'s>> {
        if self.progress.dropped.get().is_some() {
            return None;
        }

        let _waiting = InboxWait::new(&self.progress.waiting);
        let message = loop {
            if core::mem::take(&mut self.turns.due)
                && let Some(turn) = &self.hooks.turn
            {
                self.turns.next = self.inner.run_turn(turn, state).await;
            }
            if self.remaining == 0 {
                self.remaining = self.batch;
                self.yield_if_busy().await;
            }

            let next = self
                .inner
                .next(
                    &mut self.wake,
                    self.hooks,
                    &mut self.turns,
                    #[cfg(aktor_cross_core)]
                    &mut self.cursor,
                )
                .await;
            match next {
                Next::Call(message) => break message,
                Next::Turn => {
                    self.remaining -= 1;
                    self.turns.due = true;
                }
                Next::Closed => return None,
            }
        };
        self.remaining -= 1;
        self.turns.due = self.hooks.turn.is_some();

        Some(Admitted {
            inner: self.inner.clone(),
            progress: self.progress,
            completed: false,
            message,
            state,
            hooks: self.hooks,
        })
    }

    async fn yield_if_busy(&self) {
        #[cfg(aktor_browser_local)]
        if self.page {
            // A microtask can refill an empty mailbox before the browser processes the next event.
            crate::slot::yield_now().await;
            return;
        }

        if self.batch == 1 || self.turns.next != AktorNext::AfterCall || self.inner.has_work() {
            event::yield_now().await;
        }
    }
}

pin_project_lite::pin_project! {
    struct ActorFuture<F> {
        inner: Rc<Shared>,
        #[pin]
        future: Option<F>,
    }
    impl<F> PinnedDrop for ActorFuture<F> {
        fn drop(this: Pin<&mut Self>) {
            let mut this = this.project();
            let inner = this.inner;

            inner.enter(|| {
                // A waker can panic and stop the group, so record cancellation first.
                if inner.completion.result.get().is_none() {
                    inner.cancelled();
                    inner.close();
                }

                this.future.set(None);
            });
        }
    }
}
impl<F: Future> Future for ActorFuture<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<F::Output> {
        let this = self.project();
        let future = this.future.as_pin_mut().unwrap_or_else(|| consumed());

        this.inner.enter(|| future.poll(cx))
    }
}

#[derive(Default)]
struct InboxProgress {
    dropped: Cell<Option<AktorOperation>>,
    waiting: Cell<bool>,
}

struct InboxWait<'a>(&'a Cell<bool>);
impl<'a> InboxWait<'a> {
    fn new(waiting: &'a Cell<bool>) -> Self {
        waiting.set(true);
        Self(waiting)
    }
}
impl Drop for InboxWait<'_> {
    fn drop(&mut self) {
        self.0.set(false);
    }
}

#[must_use = "run the admitted call to deliver its reply"]
pub struct AktorCustomCall<'a, S> {
    pub operation: AktorOperation,
    call: Admitted<'a>,
    state: PhantomData<&'a mut S>,
}
impl<S> AktorCustomCall<'_, S> {
    pub async fn run(mut self) {
        self.call.run().await;
    }
}

struct Admitted<'a> {
    inner: Rc<Shared>,
    progress: &'a InboxProgress,
    completed: bool,
    message: Incoming,
    state: &'a mut dyn Any,
    hooks: &'a mut hooks::CallHooks<dyn Any>,
}
impl Admitted<'_> {
    async fn run(&mut self) {
        let (operation, job) = self.message.parts();
        let running = job.run(self.state, self.hooks, operation);

        self.inner.run_call(operation, running).await;

        self.completed = true;
    }
}
impl Drop for Admitted<'_> {
    fn drop(&mut self) {
        self.inner.finished();
        if self.completed {
            return;
        }

        let operation = self.message.operation();
        if operation.is_interval() || self.inner.completion.lost.get() || self.inner.is_cut() {
            return;
        }
        #[cfg(feature = "std")]
        if std::thread::panicking() {
            return;
        }

        self.progress.dropped.set(Some(operation));
    }
}

impl Shared {
    fn run_call(
        &self,
        operation: AktorOperation,
        mut running: LocalFuture<'_, ()>,
    ) -> impl Future<Output = ()> {
        #[cfg(feature = "std")]
        let mut turn = Turn::default();

        let call = poll_fn(move |cx| {
            let stopping = || self.is_stopping();
            #[cfg(feature = "std")]
            let polled = poll_turn(cx, running.as_mut(), &mut turn, stopping);
            #[cfg(not(feature = "std"))]
            let polled = poll_turn(cx, running.as_mut(), stopping);

            if ready!(polled).is_none() {
                self.completion.record_cause(er_new!(
                    operation.phase(),
                    crate::report::DEPENDENCY_STOPPED
                ));
                self.completion.stopped.set(true);
            }

            Poll::Ready(())
        });

        #[cfg(feature = "std")]
        let call = self.resume_on_panic(move || operation.phase(), call);
        call
    }

    pub fn is_stopping(&self) -> bool {
        let group = self.completion.group.borrow();
        let stopping = |(_, _, group): &(_, _, StopSignal)| group.is_stopping();

        !self.is_open() || group.as_ref().is_some_and(stopping)
    }

    #[cfg(feature = "std")]
    fn run_turn(&self, turn: &hooks::Turn, state: &mut dyn Any) -> impl Future<Output = AktorNext> {
        self.resume_on_panic(
            || AktorPhase::Turn,
            poll_fn(|_| Poll::Ready(turn.run(state))),
        )
    }

    #[cfg(not(feature = "std"))]
    async fn run_turn(&self, turn: &hooks::Turn, state: &mut dyn Any) -> AktorNext {
        turn.run(state)
    }
}

#[cfg(not(feature = "std"))]
#[derive(Er)]
struct DroppedCall {
    name: &'static str,
}

fn dropped_call(operation: AktorOperation) -> ErTree<OwnerError> {
    #[cfg(feature = "std")]
    let cause = er_new!(operation.phase(), DROPPED_CALL);
    #[cfg(not(feature = "std"))]
    let cause = DroppedCall::new(operation.name);

    er_new!(OwnerError::Runner, cause)
}

pub async fn serve<S: 'static>(inbox: AktorInbox<'_, S>) {
    serve_calls(inbox.state, inbox.calls).await;
}

async fn serve_calls(state: &mut dyn Any, mut inbox: Inbox<'_>) {
    while let Some(mut call) = inbox.next(state).await {
        call.run().await;
    }
}

type InitError = Box<dyn Any>;

pub(crate) struct Steps {
    runner: Option<RunnerStep>,
    end: Option<Box<dyn FnOnce(State) -> EndStep>>,
    start: Option<StartStep<InitError>>,
}

type Ended<'a> = LocalFuture<'a, Result<(), AktorCleanupFailure>>;
pub(crate) type RunnerStep = Box<dyn for<'a> FnOnce(&'a mut dyn Any, Inbox<'a>) -> Ended<'a>>;

pub(crate) fn every_call() -> RunnerStep {
    Box::new(|state, inbox| {
        Box::pin(async move {
            serve_calls(state, inbox).await;
            Ok(())
        })
    })
}

pub(crate) fn runner<S: 'static, Runner, Output, Form>(runner: Runner) -> RunnerStep
where
    Runner: for<'a> AsyncFnOnce(AktorInbox<'a, S>) -> Output + 'static,
    Output: AktorOutput<Form, Value = ()>,
{
    Box::new(move |state, calls| {
        let state = state.downcast_mut::<S>().unwrap_or_else(|| consumed());
        let running = runner(AktorInbox { state, calls });

        Box::pin(async move { cleanup(returned(running.await)) })
    })
}

impl Steps {
    pub fn new<S: 'static, E: 'static, End, CM: 'static>(
        start: impl AsyncFnOnce() -> Result<S, (E, String)> + 'static,
        end: End,
        runner: RunnerStep,
    ) -> Self
    where
        End: AktorEndCall<S, CM> + 'static,
        End::Err: 'static,
    {
        Self {
            runner: Some(runner),
            end: Some(Box::new(move |state| end_step::<S, CM>(end, state))),
            start: Some(start_step(start, |error| Box::new(error) as InitError)),
        }
    }
}

#[derive(Clone, Copy)]
enum Part {
    State,
    Hooks,
    End,
    Runner,
}

pub(crate) type Started = Box<dyn FnOnce(Result<(), (InitError, String)>) -> Result<(), Observed>>;

impl Owner {
    pub fn running(self, steps: Steps) -> Running {
        Running {
            steps,
            state: None,
            owner: self,
        }
    }
}

// Drop the owner last so the state destructor runs before the owner reports cancellation.
pub(crate) struct Running {
    steps: Steps,
    state: Option<State>,
    owner: Owner,
}
impl Running {
    fn serve<'a>(&'a mut self, progress: &'a InboxProgress) -> Ended<'a> {
        let runner = self.steps.runner.take().unwrap_or_else(|| consumed());
        let state = self.state.as_deref_mut().unwrap_or_else(|| consumed());

        #[cfg(aktor_cross_core)]
        if let hooks::Intervals::OnOwner(timers) = &self.owner.hooks.intervals {
            for timer in timers {
                timer.arm();
            }
        }

        let batch = self.owner.inner.batch_size();
        let inbox = Inbox {
            turns: hooks::LocalTurns::new(self.owner.hooks.turn.is_some()),
            hooks: &mut self.owner.hooks,
            inner: self.owner.inner.clone(),
            remaining: batch,
            batch,
            #[cfg(aktor_cross_core)]
            cursor: 0,
            progress,
            wake: None,
            #[cfg(aktor_browser_local)]
            page: self.owner.page,
        };
        runner(state, inbox)
    }

    fn end(&mut self) -> EndStep {
        let state = self.state.take().unwrap_or_else(|| consumed());
        let end = self.steps.end.take().unwrap_or_else(|| consumed());

        end(state)
    }

    fn discard(&mut self, part: Part) {
        match part {
            Part::State => drop(self.state.take()),
            Part::Hooks => self.owner.dispose_hooks(),
            Part::End => drop(self.steps.end.take()),
            Part::Runner => drop(self.steps.runner.take()),
        }
    }

    pub fn shared(&self) -> &Rc<Shared> {
        &self.owner.inner
    }

    pub fn completion(&self) -> Rc<Completion> {
        self.owner.inner.completion.clone()
    }

    pub fn run(self, started: Started) -> impl Future<Output = ()> {
        ActorFuture {
            inner: self.owner.inner.clone(),
            future: Some(self.run_steps(started)),
        }
    }

    async fn run_steps(mut self, started: Started) {
        let inner = self.owner.inner.clone();
        let mut primary = None;

        let result = match inner.start(&mut self, started, &mut primary).await {
            Ok(()) => inner.work(&mut self, &mut primary).await,
            Err(error) => {
                inner
                    .cleanup_failed_start(&mut self, &error, &mut primary)
                    .await;
                Err(error)
            }
        };

        let finished = async { inner.finish(result) };
        if let Err(error) = inner
            .catch_step(AktorPhase::Drop, finished, &mut primary)
            .await
        {
            inner
                .completion
                .diagnostics
                .borrow_mut()
                .push(panic_report(error).1);
        }

        #[cfg(feature = "std")]
        if let Some(payload) = primary {
            inner.resume(Reported(payload, None));
        }
    }
}

#[cfg(not(feature = "std"))]
struct Panics;
#[cfg(not(feature = "std"))]
impl Shared {
    async fn catch_step<F: Future>(
        &self,
        _: AktorPhase,
        future: F,
        _: &mut Option<Payload>,
    ) -> Result<F::Output, Panics> {
        Ok(future.await)
    }

    fn dispose_panic(&self, _: Payload) {}
}

#[cfg(feature = "std")]
fn runner_error(panic: Panics) -> ErTree<OwnerError> {
    OwnerError::Runner.er_add(panic)
}
#[cfg(not(feature = "std"))]
fn runner_error(_: Panics) -> ErTree<OwnerError> {
    er_new!(OwnerError::Runner)
}

fn panic_report(panic: Panics) -> Observed {
    (OwnerError::Runner, runner_error(panic).into())
}

async fn stopping(group: Option<&StopSignal>) {
    match group {
        Some(group) => group.wait_stopping().await,
        None => core::future::pending().await,
    }
}

impl Shared {
    fn group(&self) -> Option<StopSignal> {
        let group = self.completion.group.borrow();
        group.as_ref().map(|(_, _, group)| group.clone())
    }

    async fn start(
        &self,
        actor: &mut Running,
        started: Started,
        primary: &mut Option<Payload>,
    ) -> Result<(), Observed> {
        let group = self.group();
        let changed = self.closed.listen();

        let start = actor.steps.start.take().unwrap_or_else(|| consumed());
        let state = &mut actor.state;
        let starting = async {
            let mut stopping = pin!(stopping(group.as_ref()));
            let mut starting = pin!(async {
                self.init_evidence(crate::InitState::Entered);
                started(start.await.map(|value| {
                    *state = Some(value);
                    self.init_evidence(crate::InitState::Ready);
                }))
            });

            poll_fn(|cx| {
                changed.register(cx);
                self.poll_jobs(cx);

                if self.is_cut() || stopping.as_mut().poll(cx).is_ready() {
                    self.close();
                    return Poll::Ready(Err(OwnerError::Cancelled.observed()));
                }

                starting.as_mut().poll(cx)
            })
            .await
        };

        #[cfg(not(feature = "std"))]
        {
            let _ = primary;
            starting.await
        }
        #[cfg(feature = "std")]
        {
            let mut starting = Some(Box::pin(starting));
            let result =
                poll_fn(move |cx| self.poll_phase(&|| AktorPhase::Start, &mut starting, cx)).await;
            let Reported(payload, id) = match result {
                Ok(result) => return result,
                Err(panic) => panic,
            };

            self.lost(id);
            let report = er_new!(OwnerError::SetupPanic, panics_in(&payload));
            *primary = Some(payload);
            Err((OwnerError::SetupPanic, report.into()))
        }
    }

    async fn cleanup_failed_start(
        &self,
        actor: &mut Running,
        error: &Observed,
        primary: &mut Option<Payload>,
    ) {
        self.lost(self.fail(&error.0, &error.1));
        self.close();
        let start_panicked = primary.is_some();

        self.finish_jobs(
            primary,
            || self.close_jobs_if_idle(),
            |error| self.completion.diagnostics.borrow_mut().push(error.1),
        )
        .await;

        for part in [Part::State, Part::Hooks, Part::End, Part::Runner] {
            let discarded = async { actor.discard(part) };
            if let Err(error) = self.catch_step(AktorPhase::Drop, discarded, primary).await {
                let mut diagnostics = self.completion.diagnostics.borrow_mut();
                diagnostics.push(panic_report(error).1);
            }
        }

        if !start_panicked && let Some(payload) = primary.take() {
            self.dispose_panic(payload);
        }

        match error.0 {
            #[cfg(feature = "std")]
            OwnerError::SetupPanic => {}
            OwnerError::SetupDiagnostic { .. }
            | OwnerError::CleanupFailure { .. }
            | OwnerError::Cleanup
            | OwnerError::Runner
            | OwnerError::Cancelled => self.completion.exit.set(OwnerExit::Released),
        }
    }

    async fn work(
        &self,
        actor: &mut Running,
        primary: &mut Option<Payload>,
    ) -> Result<(), Observed> {
        self.completion.ready.set(Some(true));
        self.wake(&self.completion.changed);

        let mut result = match self.serve(actor, primary).await {
            Ok(()) => Ok(()),
            Err(error) => {
                let error = (OwnerError::Runner, error.into());
                if primary.is_none() {
                    self.lost(self.fail(&error.0, &error.1));
                }
                Err(error)
            }
        };

        let mut record = |error: Observed| {
            if result.is_err() {
                self.completion.diagnostics.borrow_mut().push(error.1);
            } else {
                result = Err(error);
            }
        };

        let closed = async { self.close() };
        if let Err(error) = self.catch_step(AktorPhase::Drop, closed, primary).await {
            record(panic_report(error));
        }

        let discarded = async { self.discard_queued() };
        if let Err(error) = self.catch_step(AktorPhase::Drop, discarded, primary).await {
            record(panic_report(error));
        }

        self.finish_jobs(primary, || self.jobs_finished(), &mut record)
            .await;

        // Drop intervals first. `end` can wait for a resource an interval holds.
        let discarded = async { actor.owner.dispose_intervals() };
        if let Err(error) = self.catch_step(AktorPhase::Drop, discarded, primary).await {
            record(panic_report(error));
        }

        let ending = self.end(actor);
        let ended = match self.catch_step(AktorPhase::End, ending, primary).await {
            Ok(result) => result,
            Err(error) => Err(panic_report(error)),
        };
        if let Err(error) = ended {
            if !matches!(error.0, OwnerError::Runner) {
                self.fail(&error.0, &error.1);
            }
            record(error);
        }

        self.finish_jobs(primary, || self.close_jobs_if_idle(), &mut record)
            .await;

        let discarded = async { actor.discard(Part::Hooks) };
        if let Err(error) = self.catch_step(AktorPhase::Drop, discarded, primary).await {
            record(panic_report(error));
        }

        result
    }

    async fn serve(
        &self,
        actor: &mut Running,
        primary: &mut Option<Payload>,
    ) -> ErResult<(), OwnerError> {
        let progress = InboxProgress::default();
        let quit = Cell::new(false);
        #[cfg(feature = "std")]
        let group = self.group();
        let changed = self.closed.listen();

        let serving = async {
            let mut serving = actor.serve(&progress);
            let mut polled = false;
            #[cfg(feature = "std")]
            let mut turn = Turn::default();
            #[cfg(feature = "std")]
            let stopping = pin!(stopping(group.as_ref()));
            #[cfg(feature = "std")]
            let mut stopping = Quiet::new(stopping);

            let mut step = |cx: &mut Context<'_>| {
                changed.register(cx);
                self.poll_jobs(cx);

                // Register for wakeup but keep serving calls. Another actor's `end` may still call this actor.
                #[cfg(feature = "std")]
                let _ = stopping.poll(cx);

                if self.completion.lost.get() {
                    return Poll::Ready(Ok(()));
                }

                if self.is_cut() {
                    let running = polled && !progress.waiting.get();
                    if running || self.has_work() {
                        self.report_cut();
                    }
                    return Poll::Ready(Ok(()));
                }

                polled = true;

                let stopping = || !self.is_open();
                #[cfg(feature = "std")]
                let turned = poll_turn(cx, serving.as_mut(), &mut turn, stopping);
                #[cfg(not(feature = "std"))]
                let turned = poll_turn(cx, serving.as_mut(), stopping);

                let Some(result) = ready!(turned) else {
                    return Poll::Ready(Err(er_new!(
                        OwnerError::Runner,
                        crate::report::DEPENDENCY_STOPPED
                    )));
                };

                let Err(failure) = result else {
                    return Poll::Ready(Ok(()));
                };
                if self.completion.asked_to_stop() && failure.only_stops {
                    quit.set(true);
                    return Poll::Ready(self.stop_passed_on(
                        AktorPhase::Runner,
                        "error from the actor loop",
                        failure,
                    ));
                }

                Poll::Ready(Err(
                    OwnerError::Runner.returned("error from the actor loop", failure)
                ))
            };

            poll_fn(|cx| {
                #[cfg(aktor_cross_core)]
                if let Some(inbox) = &self.cross_core
                    && let Some(stuck) = inbox.begin_poll(cx)
                {
                    self.stuck(stuck);
                }

                let result = step(cx);
                let Some(operation) = progress.dropped.get() else {
                    return result;
                };

                let failure = dropped_call(operation);
                Poll::Ready(Err(match result {
                    Poll::Ready(Err(error)) => failure.er_add(error),
                    Poll::Ready(Ok(())) | Poll::Pending => failure,
                }))
            })
            .await
        };

        let served = match self.catch_step(AktorPhase::Runner, serving, primary).await {
            Ok(result) => result,
            Err(error) => {
                #[cfg(feature = "std")]
                if let Some(operation) = progress.dropped.get() {
                    let failure = er_new!(operation.phase(), DROPPED_CALL);
                    self.completion.record_background(failure);
                }

                Err(runner_error(error))
            }
        };

        if quit.get() {
            return served;
        }

        served?;
        let undrained = self.is_open() || self.has_work();
        if undrained && !self.is_cut() && !self.completion.lost.get() {
            er_bail!(OwnerError::Runner, STOPPED_BEFORE_DRAINING);
        }

        Ok(())
    }

    fn report_cut(&self) {
        let running = self.watch(|watch| watch.running);
        let phase = running.map_or(AktorPhase::Runner, AktorOperation::phase);

        let failure = er_new!(phase, SHUTDOWN_CUT);
        self.lost(Some(self.completion.record_cause(failure).0));

        let cut = er_new!(OwnerError::Runner, SHUTDOWN_CUT);
        self.completion.diagnostics.borrow_mut().push(cut.into());
    }

    async fn finish_jobs(
        &self,
        primary: &mut Option<Payload>,
        finished: impl Fn() -> bool,
        mut record: impl FnMut(Observed),
    ) {
        while let Err(error) = self
            .catch_step(AktorPhase::Background, self.drain_jobs(&finished), primary)
            .await
        {
            record(panic_report(error));
            if self.jobs_finished() {
                break;
            }
        }
    }

    async fn drain_jobs(&self, finished: impl Fn() -> bool) {
        let changed = self.closed.listen();

        poll_fn(|cx| {
            changed.register(cx);
            self.poll_jobs(cx);

            if finished() {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
        .await;
    }

    fn stop_passed_on(
        &self,
        phase: AktorPhase,
        title: &str,
        failure: AktorCleanupFailure,
    ) -> ErResult<(), OwnerError> {
        self.completion.record_error(
            phase.er_save(title, failure.report),
            Some(crate::Uncounted::PassedOn),
        );

        #[cfg(feature = "std")]
        if let Err(panic) = failure.dropped {
            return Err(OwnerError::Runner.er_add(panic));
        }
        Ok(())
    }

    async fn end(&self, actor: &mut Running) -> Result<(), Observed> {
        let group = self.group();
        let changed = self.closed.listen();
        let wait = EndWait::default();

        let end = actor.end();
        let ending = async {
            if let Some(group) = &group
                && !group.cleanup_turn().await
            {
                return None;
            }

            Some(wait.track(end).await)
        };

        let ended = {
            let mut ending = pin!(ending);
            poll_fn(|cx| {
                changed.register(cx);

                if self.is_cut() {
                    return Poll::Ready(None);
                }
                if !wait.began.get() {
                    self.poll_jobs(cx);
                    if !self.jobs_finished() {
                        return Poll::Pending;
                    }
                }

                let ended = ending.as_mut().poll(cx);
                if let Poll::Ready(None) = ended {
                    self.completion.cut.set(true);
                }
                self.poll_jobs(cx);
                ended
            })
            .await
        };

        let exit = wait.exit(&ended);
        self.completion.exit.set(exit);

        let Some(result) = ended else {
            let reason = if wait.began.get() {
                "cleanup was interrupted at its shutdown deadline"
            } else {
                "cleanup did not start before the shutdown deadline"
            };
            let report = OwnerError::Cancelled.with_report(String::from(reason));
            let Some(grace) = group
                .filter(|_| exit == OwnerExit::Terminated)
                .and_then(|group| group.grace())
            else {
                return Err(report);
            };

            let failure = er_new!(AktorPhase::End, EndTimeout { grace });
            #[cfg(feature = "std")]
            let failure = match wait.timeout() {
                Some(message) => failure.er_save("call pending in `end`", message),
                None => failure,
            };
            let id = self.completion.record_cause(failure).0;

            return Err((OwnerError::CleanupFailure { id }, report.1));
        };

        match result {
            Ok(()) => Ok(()),
            Err(failure) if failure.only_stops && self.completion.asked_to_stop() => self
                .stop_passed_on(AktorPhase::End, "error from `end`", failure)
                .map_err(|panic| (OwnerError::Runner, panic.into())),
            Err(failure) => {
                let report = OwnerError::Cleanup
                    .returned("error from `end`", failure)
                    .into();
                Err((OwnerError::Cleanup, report))
            }
        }
    }
}

impl OwnerError {
    fn returned(self, label: &'static str, failure: AktorCleanupFailure) -> ErTree<Self> {
        let error = self.er_save(label, failure.report);

        #[cfg(feature = "std")]
        if let Err(panic) = failure.dropped {
            return error.er_add(panic);
        }

        error
    }
}

shows! {
    ['a, S] AktorInbox<'a, S>;
    ['a, S] AktorCustomCall<'a, S> (call => operation: call.operation);
}
