use super::*;
#[cfg(feature = "std")]
use crate::turn::{Turn, poll_turn};
use crate::{
    AktorJobOutput,
    report::{DISCARDED_CALL, SHUTDOWN_CUT, STOPPED_BEFORE_DRAINING},
    waker,
};
use core::{future::poll_fn, ops::AsyncFnOnce};
#[cfg(feature = "std")]
use core::{pin::Pin, task::ready};

pub struct AktorInbox<'a, S> {
    pub state: &'a mut S,
    hooks: &'a mut hooks::CallHooks<S>,
    inner: Rc<Inner<S>>,
    discarded: Rc<Cell<bool>>,
    waiting: &'a Cell<bool>,
    wake: Option<Rc<Waker>>,
    #[cfg(aktor_browser_local)]
    page: bool,
}
impl<S> AktorInbox<'_, S> {
    pub async fn next(&mut self) -> Option<AktorCustomCall<'_, S>> {
        if self.discarded.get() {
            return None;
        }

        let _waiting = Waiting::new(self.waiting);
        let message = next(&self.inner, &mut self.wake).await?;

        Some(AktorCustomCall {
            inner: self.inner.clone(),
            discarded: self.discarded.clone(),
            completed: false,
            operation: message.operation,
            message,
            state: self.state,
            hooks: self.hooks,
        })
    }
}

impl<S> Inner<S> {
    fn init_evidence(&self, init: crate::InitState) {
        self.jobs.completion.init.set(init);
        if let Some((_, _, group)) = self.jobs.completion.group.borrow().as_ref() {
            group.init_evidence(init);
        }
    }
}

struct Serving<'a, S>(Option<&'a Inner<S>>);

impl<S> Drop for Serving<'_, S> {
    fn drop(&mut self) {
        #[cfg(feature = "std")]
        if std::thread::panicking() {
            return;
        }
        if let Some(inner) = self.0 {
            inner.cancelled();
        }
    }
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
    inner: Rc<Inner<S>>,
    discarded: Rc<Cell<bool>>,
    completed: bool,
    pub operation: AktorOperation,
    message: Message<S>,
    state: &'a mut S,
    hooks: &'a mut hooks::CallHooks<S>,
}
impl<S> AktorCustomCall<'_, S> {
    pub async fn run(mut self) {
        let running = self.message.job.run(self.state, self.hooks, self.operation);

        #[cfg(feature = "std")]
        {
            let mut running = running;
            let mut turn = Turn::default();
            let inner = &self.inner;
            let operation = self.operation;
            let stopping = || {
                let group = inner.jobs.completion.group.borrow();
                !inner.jobs.is_open()
                    || group
                        .as_ref()
                        .is_some_and(|(_, _, group)| group.is_stopping())
            };

            let call = poll_fn(move |cx| {
                if ready!(poll_turn(cx, Pin::new(&mut running), &mut turn, stopping)).is_none() {
                    inner.jobs.completion.record_cause(er_new!(
                        operation.phase(),
                        crate::report::DEPENDENCY_STOPPED
                    ));
                }

                Poll::Ready(())
            });
            inner.capture(|| operation.phase(), call).await;
        }

        #[cfg(not(feature = "std"))]
        running.await;

        self.inner.queue.borrow_mut().watch.finished();
        self.completed = true;
    }
}
impl<S> Drop for AktorCustomCall<'_, S> {
    fn drop(&mut self) {
        if !self.completed {
            self.discarded.set(true);
            self.inner.jobs.wake(&self.inner.jobs.closed);
        }
    }
}

/// Serve the inbox until it closes, yielding every 32 calls while it's busy so the executor or browser page won't starve.
pub async fn serve<S>(mut inbox: AktorInbox<'_, S>) {
    let waiting = inbox.waiting;
    let mut remaining = 32;

    loop {
        let Some(call) = inbox.next().await else {
            return;
        };
        call.run().await;
        remaining -= 1;
        if remaining != 0 {
            continue;
        }

        remaining = 32;

        #[cfg(aktor_browser_local)]
        if inbox.page {
            // Even an empty mailbox can refill from a microtask before the browser gets a turn.
            let _waiting = Waiting::new(waiting);
            crate::slot::yield_now().await;
            continue;
        }

        if !inbox.inner.has_work() {
            continue;
        }

        let _waiting = Waiting::new(waiting);
        event::yield_now().await;
    }
}

async fn next<S>(inner: &Inner<S>, wake: &mut Option<Rc<Waker>>) -> Option<Message<S>> {
    let waiting = OwnerWait(&inner.owner_waker);
    poll_fn(|cx| {
        let next = try_next(inner);
        if next.is_ready() {
            return next;
        }

        // Reusing the executor waker can save an atomic increment and decrement per call.
        if let Some(owner) = wake.as_ref()
            && waker::same(owner, cx.waker())
        {
            waiting.0.set(Some(owner.clone()));
            return Poll::Pending;
        }

        let owner = Rc::new(cx.waker().clone());
        waiting.0.set(Some(owner.clone()));
        *wake = Some(owner);

        // Waker callbacks can enqueue work or close the actor.
        try_next(inner)
    })
    .await
}

struct OwnerWait<'a>(&'a Cell<Option<Rc<Waker>>>);
impl Drop for OwnerWait<'_> {
    fn drop(&mut self) {
        drop(self.0.take());
    }
}

fn try_next<S>(inner: &Inner<S>) -> Poll<Option<Message<S>>> {
    if !inner.jobs.is_open() && (inner.jobs.completion.lost.get() || !inner.has_work()) {
        return Poll::Ready(None);
    }

    let mut queue = inner.queue.borrow_mut();
    if (inner.prefer_service.get() || queue.is_empty())
        && let Some(message) = inner.services.borrow_mut().pop_front()
    {
        queue.watch.running = Some(message.operation);
        inner.prefer_service.set(false);
        return Poll::Ready(Some(message));
    }

    let (message, writable) = queue.pop_front();
    queue.watch.running = message.as_ref().map(|message| message.operation);
    drop(queue);

    match message {
        Some(message) => {
            inner.prefer_service.set(true);
            if writable {
                inner.jobs.wake(&inner.space);
            }
            Poll::Ready(Some(message))
        }
        None => Poll::Pending,
    }
}

impl<S> Owner<S> {
    pub(crate) async fn run_prepared<
        E,
        Setup,
        SetupFuture,
        Cleanup,
        CleanupFuture,
        Runner,
        RunnerOutput,
        RunnerForm,
    >(
        mut self,
        setup: Setup,
        cleanup: Cleanup,
        runner: Runner,
    ) where
        Setup: FnOnce() -> SetupFuture,
        SetupFuture: Future,
        SetupFuture::Output: LocalSetupOutput<S, E>,
        Cleanup: FnOnce(S) -> CleanupFuture,
        CleanupFuture: Future,
        CleanupFuture::Output: LocalCleanupOutput<E>,
        Runner: for<'a> AsyncFnOnce(AktorInbox<'a, S>) -> RunnerOutput,
        RunnerOutput: AktorJobOutput<RunnerForm, Value = ()>,
    {
        let inner = self.inner.clone();
        let changed = inner.jobs.closed.listen();
        let group = inner
            .jobs
            .completion
            .group
            .borrow()
            .as_ref()
            .map(|(_, _, group)| group.clone());
        let starting = async {
            let mut stopping = core::pin::pin!(async {
                match group {
                    Some(group) => group.wait_stopping().await,
                    None => core::future::pending().await,
                }
            });
            let mut starting = core::pin::pin!(async {
                inner.init_evidence(crate::InitState::Entered);
                setup().await.into_owner_setup()
            });

            poll_fn(|cx| {
                inner.enter(|| {
                    changed.register(cx);
                    inner.poll_jobs(cx);

                    if inner.cancelled.get() || stopping.as_mut().poll(cx).is_ready() {
                        return Poll::Ready(Err(OwnerError::Cancelled.observed()));
                    }

                    starting.as_mut().poll(cx)
                })
            })
            .await
        };

        #[cfg(feature = "std")]
        let (initialized, mut primary) = match self
            .inner
            .capture_result(|| crate::AktorPhase::Start, Box::pin(starting))
            .await
        {
            Ok(result) => (result, None),
            Err(crate::local::panic::Reported(payload, id)) => {
                self.inner.lost(id);
                let error = (
                    Rc::new(OwnerError::SetupPanic),
                    er_new!(
                        OwnerError::<()>::SetupPanic,
                        crate::panic::panic_tree(&payload)
                    )
                    .into(),
                );

                (Err(error), Some(payload))
            }
        };
        #[cfg(not(feature = "std"))]
        let initialized = starting.await;
        #[cfg(feature = "std")]
        let setup_panicked = primary.is_some();

        match initialized {
            Ok(state) => self.run_state(state, cleanup, runner).await,
            Err(error) => {
                self.inner.lost(self.inner.fail(&error.0, &error.1));
                #[cfg(feature = "std")]
                {
                    let inner = self.inner.clone();

                    if let Err(error) = inner
                        .settle(crate::AktorPhase::Drop, self.dispose_hooks(), &mut primary)
                        .await
                    {
                        inner
                            .jobs
                            .completion
                            .diagnostics
                            .borrow_mut()
                            .push(er_new!(OwnerError::<()>::Runner, error).into());
                    }

                    if let Err(error) = inner
                        .settle(
                            crate::AktorPhase::Drop,
                            async { drop(cleanup) },
                            &mut primary,
                        )
                        .await
                    {
                        inner
                            .jobs
                            .completion
                            .diagnostics
                            .borrow_mut()
                            .push(er_new!(OwnerError::<()>::Runner, error).into());
                    }

                    if let Err(error) = inner
                        .settle(
                            crate::AktorPhase::Drop,
                            async { drop(runner) },
                            &mut primary,
                        )
                        .await
                    {
                        inner
                            .jobs
                            .completion
                            .diagnostics
                            .borrow_mut()
                            .push(er_new!(OwnerError::<()>::Runner, error).into());
                    }

                    if !setup_panicked && let Some(payload) = primary.take() {
                        self.inner.dispose_panic(payload);
                    }
                }
                #[cfg(not(feature = "std"))]
                {
                    self.dispose_hooks().await;
                    drop((cleanup, runner));
                }

                if matches!(&*error.0, OwnerError::Cancelled) && inner.cancelled.get() {
                    self.inner.jobs.completion.cut_call.set(true);
                } else if !matches!(&*error.0, OwnerError::SetupPanic) {
                    self.inner.jobs.completion.cleanup_completed.set(true);
                }
                let result = Err(error.clone());

                #[cfg(feature = "std")]
                {
                    if let Err(error) = self
                        .inner
                        .settle(
                            crate::AktorPhase::Drop,
                            async {
                                self.inner.finish(result.clone());
                            },
                            &mut primary,
                        )
                        .await
                    {
                        self.inner
                            .jobs
                            .completion
                            .diagnostics
                            .borrow_mut()
                            .push(er_new!(OwnerError::<()>::Runner, error).into());
                    }

                    if let Some(payload) = primary {
                        self.inner.resume(payload);
                    }
                }
                #[cfg(not(feature = "std"))]
                self.inner.finish(result.clone());
            }
        }
    }

    async fn run_calls<Runner, RunnerOutput, RunnerForm>(
        &mut self,
        state: &mut S,
        runner: Runner,
        #[cfg(feature = "std")] group: Option<&StopSignal>,
        #[cfg(feature = "std")] primary: &mut Option<crate::local::panic::Payload>,
    ) -> ErResult<(), OwnerError>
    where
        Runner: for<'a> AsyncFnOnce(AktorInbox<'a, S>) -> RunnerOutput,
        RunnerOutput: AktorJobOutput<RunnerForm, Value = ()>,
    {
        let discarded = Rc::new(Cell::new(false));
        let waiting = Cell::new(false);
        let inner = &self.inner;
        let changed = inner.jobs.closed.listen();

        let serving = async {
            let serving = runner(AktorInbox {
                state,
                hooks: &mut self.hooks,
                inner: inner.mailbox.clone(),
                discarded: discarded.clone(),
                waiting: &waiting,
                wake: None,
                #[cfg(aktor_browser_local)]
                page: self.page,
            });

            let mut serving = core::pin::pin!(serving);
            let mut polled = false;
            #[cfg(feature = "std")]
            let mut turn = Turn::default();
            #[cfg(feature = "std")]
            let mut stopping = core::pin::pin!(group.map(StopSignal::wait_stopping));
            let mut guard = Serving(Some(inner));

            let result = poll_fn(|cx| {
                inner.enter(|| {
                    changed.register(cx);
                    inner.poll_jobs(cx);

                    // When the group starts closing, we still need this inbox open for calls from a later actor's `end`.
                    #[cfg(feature = "std")]
                    if let Some(wait) = stopping.as_mut().as_pin_mut()
                        && wait.poll(cx).is_ready()
                    {
                        stopping.set(None);
                    }

                    if inner.jobs.completion.lost.get() {
                        return Poll::Ready(Ok(()));
                    }

                    if inner.cancelled.get() {
                        // Waiting also covers the yield between batches, admitted calls can still be queued.
                        let running = polled && !waiting.get();

                        if running || inner.has_work() {
                            inner.jobs.completion.cut_call.set(true);
                            let cut = er_new!(OwnerError::<()>::Runner, SHUTDOWN_CUT);
                            let cut: OwnerFailure = cut.into();
                            #[cfg(target_has_atomic = "ptr")]
                            inner.lost(Some(
                                inner
                                    .jobs
                                    .completion
                                    .record_cause(er_new!(crate::AktorPhase::Runner, cut.clone()))
                                    .0,
                            ));
                            #[cfg(not(target_has_atomic = "ptr"))]
                            inner.lost(Some(
                                inner
                                    .jobs
                                    .completion
                                    .record_cause(er_new!(crate::AktorPhase::Runner, SHUTDOWN_CUT))
                                    .0,
                            ));
                            inner.jobs.completion.diagnostics.borrow_mut().push(cut);
                        }

                        return Poll::Ready(Ok(()));
                    }

                    polled = true;

                    #[cfg(feature = "std")]
                    let result = match poll_turn(cx, serving.as_mut(), &mut turn, || {
                        !inner.jobs.is_open()
                    }) {
                        Poll::Ready(Some(result)) => Poll::Ready(result),
                        Poll::Ready(None) => {
                            return Poll::Ready(Err(er_new!(
                                OwnerError::<()>::Runner,
                                crate::report::DEPENDENCY_STOPPED
                            )));
                        }
                        Poll::Pending => Poll::Pending,
                    };
                    #[cfg(not(feature = "std"))]
                    let result = serving.as_mut().poll(cx);

                    let (failure, error) =
                        match (discarded.get(), result.map(|output| output.into_job())) {
                            (false, Poll::Pending) => return Poll::Pending,
                            (false, Poll::Ready(Ok(()))) => return Poll::Ready(Ok(())),
                            (false, Poll::Ready(Err((error, report)))) => {
                                (OwnerError::<()>::Runner.er_save("runner", report), error)
                            }
                            (true, Poll::Pending | Poll::Ready(Ok(()))) => {
                                return Poll::Ready(Err(er_new!(
                                    OwnerError::<()>::Runner,
                                    DISCARDED_CALL
                                )));
                            }
                            (true, Poll::Ready(Err((error, report)))) => (
                                er_new!(OwnerError::<()>::Runner, DISCARDED_CALL)
                                    .er_save("runner", report),
                                error,
                            ),
                        };

                    // Drop the error after saving its report so a panicking Drop can't lose the report.
                    #[cfg(feature = "std")]
                    if let Err(panic) = crate::panic::drop_error(error) {
                        return Poll::Ready(Err(failure.er_add(panic)));
                    }
                    #[cfg(not(feature = "std"))]
                    drop(error);

                    Poll::Ready(Err(failure))
                })
            })
            .await;
            guard.0 = None;
            result
        };

        #[cfg(feature = "std")]
        let served = self
            .inner
            .settle(crate::AktorPhase::Runner, serving, primary)
            .await;
        #[cfg(feature = "std")]
        let served = match served {
            Ok(result) => result,
            Err(error) => Err(OwnerError::<()>::Runner.er_add(error)),
        };

        #[cfg(not(feature = "std"))]
        let served = serving.await;

        served.and_then(|()| {
            let undrained = self.inner.jobs.is_open()
                || !self.inner.queue.borrow().is_empty()
                || !self.inner.services.borrow().is_empty();

            if undrained && !self.inner.cancelled.get() && !self.inner.jobs.completion.lost.get() {
                Err(er_new!(OwnerError::<()>::Runner, STOPPED_BEFORE_DRAINING))
            } else {
                Ok(())
            }
        })
    }

    async fn run_state<E, Cleanup, CleanupFuture, Runner, RunnerOutput, RunnerForm>(
        mut self,
        mut state: S,
        cleanup: Cleanup,
        runner: Runner,
    ) where
        Cleanup: FnOnce(S) -> CleanupFuture,
        CleanupFuture: Future,
        CleanupFuture::Output: LocalCleanupOutput<E>,
        Runner: for<'a> AsyncFnOnce(AktorInbox<'a, S>) -> RunnerOutput,
        RunnerOutput: AktorJobOutput<RunnerForm, Value = ()>,
    {
        self.inner.init_evidence(crate::InitState::Ready);
        *self.inner.jobs.completion.ready.borrow_mut() = Some(Ok(()));
        self.inner.jobs.wake(&self.inner.jobs.completion.changed);

        let group = self
            .inner
            .jobs
            .completion
            .group
            .borrow()
            .as_ref()
            .map(|(_, _, signal)| signal.clone());

        #[cfg(feature = "std")]
        let mut primary = None;

        let result = self
            .run_calls(
                &mut state,
                runner,
                #[cfg(feature = "std")]
                group.as_ref(),
                #[cfg(feature = "std")]
                &mut primary,
            )
            .await;
        let mut result = match result {
            Ok(()) => Ok(()),
            Err(error) => Err((Rc::new(OwnerError::Runner), error.into())),
        };

        #[cfg(feature = "std")]
        let panicked = primary.is_some();
        #[cfg(not(feature = "std"))]
        let panicked = false;

        let runner_id = result
            .as_ref()
            .err()
            .filter(|_| !panicked)
            .and_then(|error| self.inner.fail(&error.0, &error.1));
        self.inner.lost(runner_id);

        let inner = self.inner.clone();
        let mut keep = |error: Observed<E>| {
            if result.is_err() {
                let later = Rc::new(error.0.without_data());
                inner.result.later.borrow_mut().push(later);
                inner.jobs.completion.diagnostics.borrow_mut().push(error.1);
            } else {
                result = Err(error);
            }
        };

        #[cfg(feature = "std")]
        if let Err(error) = self
            .inner
            .settle(
                crate::AktorPhase::Drop,
                async { self.inner.close() },
                &mut primary,
            )
            .await
        {
            keep((
                Rc::new(OwnerError::Runner),
                er_new!(OwnerError::<()>::Runner, error).into(),
            ));
        }
        #[cfg(not(feature = "std"))]
        self.inner.close();

        #[cfg(feature = "std")]
        if let Err(error) = self
            .inner
            .settle(
                crate::AktorPhase::Drop,
                async { self.inner.discard_queued() },
                &mut primary,
            )
            .await
        {
            keep((
                Rc::new(OwnerError::Runner),
                er_new!(OwnerError::<()>::Runner, error).into(),
            ));
        }
        #[cfg(not(feature = "std"))]
        self.inner.discard_queued();

        let drain_jobs = || async {
            let changed = self.inner.jobs.closed.listen();
            poll_fn(|cx| {
                self.inner.enter(|| {
                    changed.register(cx);
                    self.inner.poll_jobs(cx);
                    if self.inner.jobs_finished() {
                        Poll::Ready(())
                    } else {
                        Poll::Pending
                    }
                })
            })
            .await;
        };
        #[cfg(feature = "std")]
        while let Err(error) = self
            .inner
            .settle(crate::AktorPhase::Background, drain_jobs(), &mut primary)
            .await
        {
            keep((
                Rc::new(OwnerError::Runner),
                er_new!(OwnerError::<()>::Runner, error).into(),
            ));
            if self.inner.jobs_finished() {
                break;
            }
        }
        #[cfg(not(feature = "std"))]
        drain_jobs().await;

        let ending = async {
            let changed = self.inner.jobs.closed.listen();
            let mut ending = core::pin::pin!(async {
                let end = async { cleanup(state).await };
                match &group {
                    Some(signal) => signal.end_within(end).await,
                    None => Some(end.await),
                }
            });

            #[cfg(feature = "std")]
            let mut turn = Turn::default();
            let mut started = false;

            let output = poll_fn(|cx| {
                self.inner.enter(|| {
                    changed.register(cx);
                    let cancelled = self.inner.cancelled.get();
                    if cancelled && !started {
                        return Poll::Ready(Some(None));
                    }

                    started = true;
                    #[cfg(feature = "std")]
                    let output = poll_turn(cx, ending.as_mut(), &mut turn, || {
                        !self.inner.jobs.is_open()
                    });
                    #[cfg(not(feature = "std"))]
                    let output = ending.as_mut().poll(cx).map(Some);

                    if cancelled && output.is_pending() {
                        Poll::Ready(Some(None))
                    } else {
                        output
                    }
                })
            })
            .await;

            let Some(output) = output else {
                let failed = OwnerError::CleanupFailure { id: None }
                    .with_report(String::from(crate::report::DEPENDENCY_STOPPED));
                return Err(failed);
            };

            let Some(output) = output else {
                self.inner.jobs.completion.ran_out.set(true);
                let failed = OwnerError::Cancelled.with_report(String::from(
                    "cleanup was interrupted at its shutdown deadline",
                ));
                return Err(failed);
            };

            let result = output.into_owner_cleanup();
            self.inner.jobs.completion.cleanup_completed.set(true);
            result
        };

        #[cfg(feature = "std")]
        let mut cleaned = match self
            .inner
            .settle(crate::AktorPhase::End, ending, &mut primary)
            .await
        {
            Ok(result) => result,
            Err(error) => Err((
                Rc::new(OwnerError::Runner),
                er_new!(OwnerError::<()>::Runner, error).into(),
            )),
        };
        #[cfg(not(feature = "std"))]
        let mut cleaned = ending.await;

        if let Err((error, report)) = &mut cleaned
            && !matches!(**error, OwnerError::Runner)
        {
            let id = self.inner.fail(error, report);

            if let Some(OwnerError::CleanupFailure { id: stored }) = Rc::get_mut(error) {
                *stored = id;
            }
        }
        if let Err(error) = cleaned {
            keep(error);
        }

        #[cfg(feature = "std")]
        if let Err(error) = inner
            .settle(crate::AktorPhase::Drop, self.dispose_hooks(), &mut primary)
            .await
        {
            keep((
                Rc::new(OwnerError::Runner),
                er_new!(OwnerError::<()>::Runner, error).into(),
            ));
        }
        #[cfg(not(feature = "std"))]
        self.dispose_hooks().await;

        #[cfg(feature = "std")]
        if let Err(error) = self
            .inner
            .settle(
                crate::AktorPhase::Drop,
                async {
                    self.inner.finish(result.clone());
                },
                &mut primary,
            )
            .await
        {
            self.inner
                .jobs
                .completion
                .diagnostics
                .borrow_mut()
                .push(er_new!(OwnerError::<()>::Runner, error).into());
        }

        #[cfg(not(feature = "std"))]
        self.inner.finish(result.clone());

        #[cfg(feature = "std")]
        if let Some(payload) = primary {
            self.inner.resume(payload);
        }
    }
}

pub trait LocalCleanupOutput<E> {
    fn into_owner_cleanup(self) -> Result<(), Observed<E>>;
}
impl<E> LocalCleanupOutput<E> for Result<(), (E, String)> {
    fn into_owner_cleanup(self) -> Result<(), Observed<E>> {
        match self {
            Ok(()) => Ok(()),
            Err((data, report)) => Err(OwnerError::Cleanup(data).with_report(report)),
        }
    }
}
pub trait LocalSetupOutput<S, E> {
    fn into_owner_setup(self) -> Result<S, Observed<E>>;
}
impl<S, E> LocalSetupOutput<S, E> for Result<S, (E, String)> {
    fn into_owner_setup(self) -> Result<S, Observed<E>> {
        match self {
            Ok(state) => Ok(state),
            Err((data, report)) => Err(OwnerError::Setup(data).with_report(report)),
        }
    }
}
impl<S, C, E: 'static> LocalSetupOutput<S, C>
    for (
        Result<S, (crate::setup::StartFailure<E>, crate::FailureId)>,
        crate::setup::ready::Startup<E>,
    )
{
    fn into_owner_setup(self) -> Result<S, Observed<C>> {
        let (result, ready) = self;

        match result {
            Ok(state) => {
                ready.send(Ok(()));
                Ok(state)
            }
            Err((failure, primary)) => {
                let report = failure.er_snapshot();
                ready.send(Err(failure));
                let error = OwnerError::SetupDiagnostic { id: primary };
                let cause = error.without_data().er_save("startup", report);
                Err((Rc::new(error), cause.into()))
            }
        }
    }
}
