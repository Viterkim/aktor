use super::mailbox::{Incoming, Next};
use super::*;
#[cfg(not(feature = "std"))]
use crate::local::turn::poll_turn;
use crate::{
    AktorCleanupFailure, AktorJobOutput, AktorNext, AktorPhase, OwnerExit,
    message::consumed,
    report::{EndTimeout, SHUTDOWN_CUT, STOPPED_BEFORE_DRAINING},
    setup::closures::{AktorEndCall, EndStep, StartStep, State, cleanup, end_step, start_step},
    waker::Theirs,
};
#[cfg(feature = "std")]
use crate::{
    local::panic::{Caught, Payload, Reported},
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
    seen: &'a Seen,
    wake: Option<Rc<Theirs>>,
    turns: hooks::LocalTurns,
    #[cfg(aktor_browser_local)]
    page: bool,
}
impl Inbox<'_> {
    async fn next<'s>(&'s mut self, state: &'s mut dyn Any) -> Option<Admitted<'s>> {
        if self.seen.dropped.get().is_some() {
            return None;
        }

        let _waiting = Waiting::new(&self.seen.waiting);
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
            seen: self.seen,
            completed: false,
            message,
            state,
            hooks: self.hooks,
        })
    }

    async fn yield_if_busy(&self) {
        // The cut call only gets one more poll, and a yield in that poll looks like it didn't finish.
        if self.inner.is_cut() {
            return;
        }

        #[cfg(aktor_browser_local)]
        if self.page {
            // Even an empty mailbox can refill from a microtask before the browser gets a turn.
            crate::slot::yield_now().await;
            return;
        }

        if self.batch == 1 || self.turns.next != AktorNext::AfterCall || self.inner.has_work() {
            event::yield_now().await;
        }
    }
}

pin_project_lite::pin_project! {
    struct Inside<F> {
        inner: Rc<Shared>,
        #[pin]
        future: Option<F>,
    }
    impl<F> PinnedDrop for Inside<F> {
        fn drop(this: Pin<&mut Self>) {
            let mut this = this.project();
            let inner = this.inner;

            inner.enter(|| {
                // We got dropped halfway. That has to be in the report before a panicking waker stops the group, and
                // nobody runs a job from in here anymore.
                if inner.completion.result.get().is_none() {
                    inner.cancelled();
                    inner.close();
                }

                this.future.set(None);
            });
        }
    }
}
impl<F: Future> Future for Inside<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<F::Output> {
        let this = self.project();
        let future = this.future.as_pin_mut().unwrap_or_else(|| consumed());

        this.inner.enter(|| future.poll(cx))
    }
}

#[derive(Default)]
struct Seen {
    dropped: Cell<Option<AktorOperation>>,
    waiting: Cell<bool>,
}

struct Waiting<'a>(&'a Cell<bool>);
impl<'a> Waiting<'a> {
    fn new(waiting: &'a Cell<bool>) -> Self {
        waiting.set(true);
        Self(waiting)
    }
}
impl Drop for Waiting<'_> {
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
    seen: &'a Seen,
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

        self.seen.dropped.set(Some(operation));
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
        let call = self.capture(move || operation.phase(), call);
        call
    }

    pub fn is_stopping(&self) -> bool {
        let group = self.completion.group.borrow();
        let stopping = |(_, _, group): &(_, _, StopSignal)| group.is_stopping();

        !self.is_open() || group.as_ref().is_some_and(stopping)
    }
}

impl Shared {
    #[cfg(feature = "std")]
    fn run_turn(&self, turn: &hooks::Turn, state: &mut dyn Any) -> impl Future<Output = AktorNext> {
        self.capture(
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
    Output: AktorJobOutput<Form, Value = ()>,
{
    Box::new(move |state, calls| {
        let state = state.downcast_mut::<S>().unwrap_or_else(|| consumed());
        let running = runner(AktorInbox { state, calls });

        Box::pin(async move { cleanup(running.await.into_job()) })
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

// The owner has to drop last, that publishes the result.
pub(crate) struct Running {
    steps: Steps,
    state: Option<State>,
    owner: Owner,
}
impl Running {
    fn serve<'a>(&'a mut self, seen: &'a Seen) -> Ended<'a> {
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
            seen,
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
        Inside {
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
                inner.refuse(&mut self, &error, &mut primary).await;
                Err(error)
            }
        };

        let finished = async { inner.finish(result) };
        if let Err(error) = inner.settle(AktorPhase::Drop, finished, &mut primary).await {
            inner
                .completion
                .diagnostics
                .borrow_mut()
                .push(caught(error).1);
        }

        if let Some(payload) = primary {
            inner.resume(payload);
        }
    }
}

#[cfg(not(feature = "std"))]
struct Payload;
#[cfg(not(feature = "std"))]
struct Caught;
#[cfg(not(feature = "std"))]
impl Shared {
    async fn settle<F: Future>(
        &self,
        _: AktorPhase,
        future: F,
        _: &mut Option<Payload>,
    ) -> Result<F::Output, Caught> {
        Ok(future.await)
    }

    async fn catch_start<F: Future>(&self, starting: F, _: &mut Option<Payload>) -> F::Output {
        starting.await
    }

    fn dispose_panic(&self, _: Payload) {}

    fn resume(&self, _: Payload) {}
}

#[cfg(feature = "std")]
impl Shared {
    async fn catch_start(
        &self,
        starting: impl Future<Output = Result<(), Observed>>,
        primary: &mut Option<Payload>,
    ) -> Result<(), Observed> {
        let Reported(payload, id) = match self
            .capture_result(|| AktorPhase::Start, Box::pin(starting))
            .await
        {
            Ok(result) => return result,
            Err(reported) => reported,
        };

        self.lost(id);
        let report = er_new!(OwnerError::SetupPanic, panics_in(&payload));
        *primary = Some(payload);
        Err((OwnerError::SetupPanic, report.into()))
    }
}

#[cfg(feature = "std")]
fn panicked(panic: Caught) -> ErTree<OwnerError> {
    OwnerError::Runner.er_add(panic)
}
#[cfg(not(feature = "std"))]
fn panicked(_: Caught) -> ErTree<OwnerError> {
    er_new!(OwnerError::Runner)
}

fn caught(panic: Caught) -> Observed {
    (OwnerError::Runner, panicked(panic).into())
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

        // Take it out here, the user's closure has to drop inside the catch even when we never get to poll it.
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
                self.poll_jobs(cx, self.is_cut());

                if self.is_cut() || stopping.as_mut().poll(cx).is_ready() {
                    self.close();
                    return Poll::Ready(Err(OwnerError::Cancelled.observed()));
                }

                starting.as_mut().poll(cx)
            })
            .await
        };

        self.catch_start(starting, primary).await
    }

    async fn refuse(&self, actor: &mut Running, error: &Observed, primary: &mut Option<Payload>) {
        self.lost(self.fail(&error.0, &error.1));
        self.close();
        let panicked = primary.is_some();

        self.finish_jobs(
            primary,
            || self.is_cut(),
            || self.jobs_over(),
            |error| self.completion.diagnostics.borrow_mut().push(error.1),
        )
        .await;

        for part in [Part::State, Part::Hooks, Part::End, Part::Runner] {
            let discarded = async { actor.discard(part) };
            if let Err(error) = self.settle(AktorPhase::Drop, discarded, primary).await {
                let mut diagnostics = self.completion.diagnostics.borrow_mut();
                diagnostics.push(caught(error).1);
            }
        }

        if !panicked && let Some(payload) = primary.take() {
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

        let mut keep = |error: Observed| {
            if result.is_err() {
                self.completion.diagnostics.borrow_mut().push(error.1);
            } else {
                result = Err(error);
            }
        };

        let closed = async { self.close() };
        if let Err(error) = self.settle(AktorPhase::Drop, closed, primary).await {
            keep(caught(error));
        }
        let discarded = async { self.discard_queued() };
        if let Err(error) = self.settle(AktorPhase::Drop, discarded, primary).await {
            keep(caught(error));
        }

        let finished = || self.jobs_finished();
        self.finish_jobs(primary, || self.is_cut(), finished, &mut keep)
            .await;

        // Drop the intervals before `end`, it can wait for something an interval still holds.
        let discarded = async { actor.owner.dispose_intervals() };
        if let Err(error) = self.settle(AktorPhase::Drop, discarded, primary).await {
            keep(caught(error));
        }

        let ending = self.end(actor);
        let ended = match self.settle(AktorPhase::End, ending, primary).await {
            Ok(result) => result,
            Err(error) => Err(caught(error)),
        };
        if let Err(error) = ended {
            if !matches!(error.0, OwnerError::Runner) {
                self.fail(&error.0, &error.1);
            }
            keep(error);
        }

        // Now the jobs that `end` started. A cut from before `end` was only for a call, so it doesn't count for them.
        let is_cut = || Cut::ends(self.cut.get());
        self.finish_jobs(primary, is_cut, || self.jobs_over(), &mut keep)
            .await;

        let discarded = async { actor.discard(Part::Hooks) };
        if let Err(error) = self.settle(AktorPhase::Drop, discarded, primary).await {
            keep(caught(error));
        }

        result
    }

    async fn serve(
        &self,
        actor: &mut Running,
        primary: &mut Option<Payload>,
    ) -> ErResult<(), OwnerError> {
        let seen = Seen::default();
        #[cfg(feature = "std")]
        let (quit, group) = (Cell::new(false), self.group());
        let changed = self.closed.listen();

        let serving = async {
            let mut serving = actor.serve(&seen);
            let mut polled = false;
            #[cfg(feature = "std")]
            let mut turn = Turn::default();
            #[cfg(feature = "std")]
            let stopping = pin!(stopping(group.as_ref()));
            #[cfg(feature = "std")]
            let mut stopping = Quiet::new(stopping);

            let mut step = |cx: &mut Context<'_>| {
                changed.register(cx);
                self.poll_jobs(cx, self.is_cut());

                // When the group starts closing, this inbox stays open for calls from the `end` of a later actor. We
                // only poll `stopping` to get another turn.
                #[cfg(feature = "std")]
                let _ = stopping.poll(cx);

                if self.completion.lost.get() {
                    return Poll::Ready(Ok(()));
                }

                // `waiting` is also set during the yield between batches, and calls can still be queued then.
                let running = polled && !seen.waiting.get();
                let is_cut = self.is_cut();
                if is_cut && !running {
                    if self.has_work() {
                        self.cut();
                    }
                    return Poll::Ready(Ok(()));
                }

                polled = true;

                let stopping = || !self.is_open();
                #[cfg(feature = "std")]
                let turned = poll_turn(cx, serving.as_mut(), &mut turn, stopping);
                #[cfg(not(feature = "std"))]
                let turned = poll_turn(cx, serving.as_mut(), stopping);

                let result = match turned {
                    Poll::Ready(Some(result)) => Poll::Ready(result),
                    Poll::Ready(None) => {
                        return Poll::Ready(Err(er_new!(
                            OwnerError::Runner,
                            crate::report::DEPENDENCY_STOPPED
                        )));
                    }
                    Poll::Pending => Poll::Pending,
                };

                // The answer can be there already, so a cut call got that one last poll.
                if is_cut && (result.is_pending() || self.has_work()) {
                    self.cut();
                    return Poll::Ready(Ok(()));
                }

                let Err(failure) = ready!(result) else {
                    return Poll::Ready(Ok(()));
                };
                #[cfg(feature = "std")]
                if turn.quit {
                    quit.set(true);
                    let returned =
                        AktorPhase::Runner.er_save("what your loop returned", failure.report);
                    self.completion
                        .record_error(returned, Some(crate::Uncounted::WhileClosing));

                    return Poll::Ready(match failure.dropped {
                        Ok(()) => Ok(()),
                        Err(panic) => Err(OwnerError::Runner.er_add(panic)),
                    });
                }

                Poll::Ready(Err(
                    OwnerError::Runner.returned("what your loop returned", failure)
                ))
            };

            let mut tick = None;
            poll_fn(|cx| {
                let (ticks, result) = self.poll_work(cx, &mut step);

                if ticks && result.is_pending() {
                    self.tick(&mut tick, cx);
                } else {
                    tick = None;
                }

                let Some(operation) = seen.dropped.get() else {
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

        let served = match self.settle(AktorPhase::Runner, serving, primary).await {
            Ok(result) => result,
            Err(error) => {
                #[cfg(feature = "std")]
                if let Some(operation) = seen.dropped.get() {
                    let failure = er_new!(operation.phase(), DROPPED_CALL);
                    self.completion.record_background(failure);
                }

                Err(panicked(error))
            }
        };

        // The quit already gave it an error, so don't also blame it for the calls it left.
        #[cfg(feature = "std")]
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

    #[cold]
    fn tick(&self, tick: &mut Option<LocalFuture<'static, ()>>, cx: &mut Context<'_>) {
        let group = self.completion.group.borrow();
        let Some((_, _, StopSignal::Local(kill))) = &*group else {
            return;
        };

        while self.watch(|watch| watch.ticks()) {
            let timer = tick.get_or_insert_with(|| kill.tick());
            if timer.as_mut().poll(cx).is_pending() {
                return;
            }

            *tick = None;
            self.watch(|watch| watch.ticked());
        }
    }

    fn cut(&self) {
        self.completion.cut_call.set(true);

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
        cut: impl Fn() -> bool,
        over: impl Fn() -> bool,
        mut keep: impl FnMut(Observed),
    ) {
        while let Err(error) = self
            .settle(
                AktorPhase::Background,
                self.drain_jobs(&cut, &over),
                primary,
            )
            .await
        {
            keep(caught(error));
            if self.jobs_finished() {
                break;
            }
        }
    }

    async fn drain_jobs(&self, cut: impl Fn() -> bool, over: impl Fn() -> bool) {
        let changed = self.closed.listen();

        poll_fn(|cx| {
            changed.register(cx);
            self.poll_jobs(cx, cut());

            if over() {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
        .await;
    }

    async fn end(&self, actor: &mut Running) -> Result<(), Observed> {
        let group = self.group();
        let changed = self.closed.listen();
        let wait = EndWait::default();

        // Take it out here, the state in it has to drop inside the catch.
        let end = actor.end();
        let bounded = async {
            let end = wait.track(end);
            match &group {
                Some(group) => group.end_within(end).await,
                None => Some(end.await),
            }
        };

        let ended = {
            let mut ending = pin!(bounded);
            poll_fn(|cx| {
                changed.register(cx);

                if Cut::ends(self.cut.get()) {
                    return Poll::Ready(None);
                }
                if !wait.began.get() {
                    self.poll_jobs(cx, self.is_cut());
                    if !self.jobs_finished() {
                        return Poll::Pending;
                    }
                }

                let ended = ending.as_mut().poll(cx);
                // `end` can wait for a job it just started.
                self.poll_jobs(cx, false);
                ended
            })
            .await
        };

        let exit = wait.exit(&ended);
        self.completion.exit.set(exit);
        self.completion.ran_out.set(exit == OwnerExit::Terminated);

        let Some(result) = ended else {
            let lost = self.completion.lost.get() || self.completion.cut_call.get();
            if exit != OwnerExit::Terminated && !lost {
                return Ok(());
            }

            let report = OwnerError::Cancelled.with_report(String::from(
                "cleanup was interrupted at its shutdown deadline",
            ));
            let Some(group) = group.filter(|_| exit == OwnerExit::Terminated) else {
                return Err(report);
            };

            let grace = group.grace();
            let failure = er_new!(AktorPhase::End, EndTimeout { grace });
            #[cfg(feature = "std")]
            let failure = match wait.timeout() {
                Some(message) => failure.er_save("what it waited for", message),
                None => failure,
            };
            let id = self.completion.record_cause(failure).0;

            return Err((OwnerError::CleanupFailure { id }, report.1));
        };

        match result {
            Ok(()) => Ok(()),
            Err(failure) => {
                let report = OwnerError::Cleanup
                    .returned("what your `end` returned", failure)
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
