use super::*;
use crate::{
    AktorJobOutput,
    report::{DISCARDED_CALL, SHUTDOWN_CUT, STOPPED_BEFORE_DRAINING},
};
use core::{future::poll_fn, ops::AsyncFnOnce};

pub struct AktorInbox<'a, S> {
    pub state: &'a mut S,
    hooks: &'a mut hooks::CallHooks<S>,
    inner: Rc<Inner<S>>,
    discarded: Rc<Cell<bool>>,
    waiting: &'a Cell<bool>,
    #[cfg(aktor_browser_local)]
    page: bool,
}
impl<S> AktorInbox<'_, S> {
    pub async fn next(&mut self) -> Option<AktorCustomCall<'_, S>> {
        let _waiting = Waiting::new(self.waiting);
        let message = next(&self.inner).await?;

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
    pub operation: Operation,
    message: Message<S>,
    state: &'a mut S,
    hooks: &'a mut hooks::CallHooks<S>,
}
impl<S> AktorCustomCall<'_, S> {
    pub async fn run(mut self) {
        let running = self.message.job.run(self.state, self.hooks, self.operation);

        #[cfg(feature = "std")]
        self.inner.capture(|| self.operation.phase(), running).await;

        #[cfg(not(feature = "std"))]
        running.await;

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

/// Serves the inbox until it closes, the loop a Custom runner wants.
///
/// It gives the executor a turn every 32 calls when more work is waiting, so a busy actor
/// can't starve its neighbours. On the page that turn goes to the browser instead.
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
            // An empty mailbox says nothing here. A caller awaiting each reply refills it from
            // a microtask, and the page never gets a turn unless a timer gives it one.
            let _waiting = Waiting::new(waiting);
            crate::timeout::browser_sleep(core::time::Duration::ZERO).await;
            continue;
        }

        if !inbox.inner.has_work() {
            continue;
        }
        let _waiting = Waiting::new(waiting);
        let mut yielded = false;

        poll_fn(|cx| {
            if yielded {
                Poll::Ready(())
            } else {
                yielded = true;
                cx.waker().wake_by_ref();
                Poll::Pending
            }
        })
        .await;
    }
}

async fn next<S>(inner: &Inner<S>) -> Option<Message<S>> {
    let waiting = OwnerWait(&inner.owner_waker);
    poll_fn(|cx| {
        let next = try_next(inner);
        if next.is_pending() && event::register(waiting.0, cx.waker()) {
            // Waker callbacks can enqueue work or close the actor.
            return try_next(inner);
        }
        next
    })
    .await
}

struct OwnerWait<'a>(&'a RefCell<Option<Waker>>);
impl Drop for OwnerWait<'_> {
    fn drop(&mut self) {
        drop(self.0.take());
    }
}

fn try_next<S>(inner: &Inner<S>) -> Poll<Option<Message<S>>> {
    if !inner.jobs.is_open() && !inner.has_work() {
        return Poll::Ready(None);
    }

    if (inner.prefer_service.get() || inner.queue.borrow().is_empty())
        && let Some(message) = inner.services.borrow_mut().pop_front()
    {
        inner.prefer_service.set(false);
        return Poll::Ready(Some(message));
    }

    let (message, was_full) = {
        let mut queue = inner.queue.borrow_mut();
        let was_full = queue.len() == inner.capacity;
        (queue.pop_front(), was_full)
    };

    match message {
        Some(message) => {
            inner.prefer_service.set(true);
            if was_full {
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
        RunnerError,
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
        RunnerOutput: AktorJobOutput<RunnerError, Value = ()>,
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

    async fn run_state<E, Cleanup, CleanupFuture, Runner, RunnerOutput, RunnerError>(
        mut self,
        mut state: S,
        cleanup: Cleanup,
        runner: Runner,
    ) where
        Cleanup: FnOnce(S) -> CleanupFuture,
        CleanupFuture: Future,
        CleanupFuture::Output: LocalCleanupOutput<E>,
        Runner: for<'a> AsyncFnOnce(AktorInbox<'a, S>) -> RunnerOutput,
        RunnerOutput: AktorJobOutput<RunnerError, Value = ()>,
    {
        self.inner.init_evidence(crate::InitState::Ready);
        *self.inner.jobs.completion.ready.borrow_mut() = Some(Ok(()));
        self.inner.jobs.wake(&self.inner.jobs.completion.changed);

        let discarded = Rc::new(Cell::new(false));
        let waiting = Cell::new(false);
        let inner = self.inner.clone();
        let changed = inner.jobs.closed.listen();
        let serving = async {
            let serving = runner(AktorInbox {
                state: &mut state,
                hooks: &mut self.hooks,
                inner: inner.mailbox.clone(),
                discarded: discarded.clone(),
                waiting: &waiting,
                #[cfg(aktor_browser_local)]
                page: self.page,
            });

            let mut serving = core::pin::pin!(serving);
            let mut polled = false;
            #[cfg(feature = "std")]
            let mut turn = crate::turn::Turn::default();
            let mut guard = Serving(Some(&inner));

            let result = poll_fn(|cx| {
                inner.enter(|| {
                    changed.register(cx);
                    inner.poll_jobs(cx);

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

                    // A call waiting on an actor that's gone never answers. Once this one stops, let
                    // it go like a native call whose dependency closed, so `end` still gets its turn.
                    #[cfg(feature = "std")]
                    let result =
                        match crate::turn::poll_turn(cx, serving.as_mut(), &mut turn, || {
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

                    // Nobody holds a receipt for the runner, so only its report text stays. A
                    // dropped call and the runner's own failure both go in the report.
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

                    // The error drops once its report is saved, a panicking `Drop` can't take
                    // the report with it.
                    #[cfg(feature = "std")]
                    if let Some(panic) = crate::panic::drop_error(error) {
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
        let mut primary = None;

        #[cfg(feature = "std")]
        let served = self
            .inner
            .settle(crate::AktorPhase::Runner, serving, &mut primary)
            .await;
        #[cfg(feature = "std")]
        let served = match served {
            Ok(result) => result,
            Err(error) => Err(OwnerError::<()>::Runner.er_add(error)),
        };

        #[cfg(not(feature = "std"))]
        let served = serving.await;

        let result = served.and_then(|()| {
            let undrained = self.inner.jobs.is_open()
                || !self.inner.queue.borrow().is_empty()
                || !self.inner.services.borrow().is_empty();

            // Cancelled calls are dropped on purpose, only a runner that quit early failed.
            if undrained && !self.inner.cancelled.get() {
                Err(er_new!(OwnerError::<()>::Runner, STOPPED_BEFORE_DRAINING))
            } else {
                Ok(())
            }
        });
        let mut result = match result {
            Ok(()) => Ok(()),
            Err(error) => Err((Rc::new(OwnerError::Runner), error.into())),
        };

        // A panicking runner was reported when it panicked.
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

        let group = self
            .inner
            .jobs
            .completion
            .group
            .borrow()
            .as_ref()
            .map(|(_, _, signal)| signal.clone());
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
            let mut turn = crate::turn::Turn::default();

            // `None` when `end` waits on an actor that's gone. The mailbox is closed by now, so it
            // lets go right away instead of spending the grace, like the body does.
            let output = poll_fn(|cx| {
                self.inner.enter(|| {
                    changed.register(cx);
                    if self.inner.cancelled.get() {
                        return Poll::Ready(Some(None));
                    }

                    #[cfg(feature = "std")]
                    return crate::turn::poll_turn(cx, ending.as_mut(), &mut turn, || {
                        !self.inner.jobs.is_open()
                    });
                    #[cfg(not(feature = "std"))]
                    ending.as_mut().poll(cx).map(Some)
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
