use super::*;
use crate::{AktorJob, AktorJobError, AktorJobOutput, Delivery};
use alloc::vec::Vec;
use core::{convert::Infallible, future::poll_fn, pin::Pin, task::Context};

pub struct Jobs {
    pub(super) queued: RefCell<Vec<Work>>,
    pub(super) completion: Rc<Completed>,
    pub(super) closed: Event,
    #[cfg(not(feature = "std"))]
    pub(super) open: Cell<bool>,
    #[cfg(feature = "std")]
    pub stop: alloc::sync::Arc<crate::stopping::LocalStop>,
}

pub(super) struct Work {
    policy: AktorJob,
    future: LocalFuture<'static, ()>,
    cut: Option<Box<dyn FnOnce(Option<Delivery>)>>,
    caller: &'static core::panic::Location<'static>,
    /// Like the owner's body, a job waiting on a gone actor lets go once the owner stops.
    #[cfg(feature = "std")]
    turn: crate::turn::Turn,
}

/// Who hands a job in. A runner's own spawn is dropped once the runner is closing, like a native
/// runner's. The actor's own jobs follow the actor.
#[derive(Clone, Copy)]
pub enum JobFrom {
    Member,
    #[cfg(aktor_browser_local)]
    Runner,
}

type JobResult<T, E> = Result<T, (AktorJobError<E>, String)>;

/// Dropping the receipt leaves the job running on its actor.
pub struct LocalJob<T, E = Infallible>(Rc<JobState<T, E>>);

struct JobState<T, E> {
    result: RefCell<Option<Result<T, AktorJobError<E>>>>,
    delivery: RefCell<Option<Delivery>>,
    joiner: RefCell<Option<Waker>>,
    /// Set by `abort()`, the job checks it before each poll.
    aborted: Cell<bool>,
    /// The actor's waker from the job's last poll, so `abort()` gets the job dropped right away.
    job: RefCell<Option<Waker>>,
}

impl<T, E> JobState<T, E> {
    fn finish(&self, result: Result<T, AktorJobError<E>>, delivery: Option<Delivery>) {
        // An aborted receipt already said Unfinished, the job's own end comes too late.
        if self.aborted.get() {
            return;
        }

        *self.result.borrow_mut() = Some(result);
        *self.delivery.borrow_mut() = delivery;

        let joiner = self.joiner.borrow_mut().take();
        if let Some(joiner) = joiner {
            super::wake(joiner);
        }
    }

    /// Called where the job is polled, an aborted job isn't polled again.
    fn stopped(&self, cx: &Context<'_>) -> bool {
        if self.aborted.get() {
            return true;
        }

        event::register(&self.job, cx.waker());
        false
    }
}

impl<T, E> LocalJob<T, E> {
    /// The receipt resolves to `AktorJobError::Unfinished` now, and the job is dropped at its next
    /// turn instead of running. A job that already finished keeps its result.
    pub fn abort(&self) {
        let state = &self.0;
        if state.aborted.get() || state.result.borrow().is_some() {
            return;
        }

        state.finish(Err(AktorJobError::Unfinished), None);
        state.aborted.set(true);

        // A job parked on a read would keep what it holds until something else woke the actor.
        let job = state.job.borrow_mut().take();
        if let Some(job) = job {
            super::wake(job);
        }
    }
}
impl<T, E: 'static> Future for LocalJob<T, E> {
    type Output = JobResult<T, E>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let state = &self.0;

        // Registered before the check, cloning the waker can drive the actor and finish the job.
        event::register(&state.joiner, cx.waker());
        let Some(result) = state.result.borrow_mut().take() else {
            return Poll::Pending;
        };

        Poll::Ready(
            result.map_err(|error| match state.delivery.borrow().as_ref() {
                Some(delivery) => (error, delivery.report()),
                None => error.into(),
            }),
        )
    }
}

/// A job's own output, its error not recorded yet.
type Returned<T, E> = Result<T, (E, ErTree<crate::AktorPhase>)>;

impl<S: 'static, Role, Clock, Member> Handle<S, Role, Clock, Member> {
    /// Run a job beside this actor's calls. `DropAtStop` jobs are dropped during close
    /// (`AktorJobError::Unfinished`); `FinishBeforeEnd` jobs keep running until they finish or
    /// shutdown runs out of grace.
    #[track_caller]
    pub fn spawn<O: AktorJobOutput<E> + 'static, E: 'static>(
        &self,
        job: impl Future<Output = O> + 'static,
        policy: AktorJob,
    ) -> LocalJob<O::Value, E>
    where
        O::Value: 'static,
    {
        self.admit_job(
            job,
            policy,
            core::panic::Location::caller(),
            JobFrom::Member,
        )
    }

    /// `spawn` for aktor's own callers, which say where the job came from.
    pub(crate) fn admit_job<O: AktorJobOutput<E> + 'static, E: 'static>(
        &self,
        job: impl Future<Output = O> + 'static,
        policy: AktorJob,
        caller: &'static core::panic::Location<'static>,
        from: JobFrom,
    ) -> LocalJob<O::Value, E>
    where
        O::Value: 'static,
    {
        let receipt = Rc::new(JobState {
            result: RefCell::new(None),
            delivery: RefCell::new(None),
            joiner: RefCell::new(None),
            aborted: Cell::new(false),
            job: RefCell::new(None),
        });
        let runner_closing = match from {
            JobFrom::Member => false,
            #[cfg(aktor_browser_local)]
            JobFrom::Runner => self.inner.jobs.completion.runner_closing(),
        };

        let state = receipt.clone();
        let output = move |owner: &Completed, returned: Returned<O::Value, E>| match returned {
            Ok(value) => state.finish(Ok(value), None),
            Err((data, failure)) => {
                let delivery = owner.record_cause(failure);
                let error = AktorJobError::Application(data);
                state.finish(Err(error), Some(delivery));
            }
        };
        let state = receipt.clone();
        let lost = move |error, delivery| state.finish(Err(error), delivery);

        if runner_closing {
            drop(job);
            lost(AktorJobError::Unfinished, None);
        } else {
            let state = Some(receipt.clone());
            self.inner
                .jobs
                .queue_job(job, policy, caller, state, output, lost);
        }
        LocalJob(receipt)
    }

    /// The runner's work, which has no receipt. Its value or typed error goes to `save` like
    /// native's `Handover::WithReport`: the error only when its failure made the close report,
    /// both decided under the lock the report freezes with. What `save` leaves over is dropped
    /// after that lock.
    #[cfg(aktor_browser_local)]
    pub(crate) fn admit_work<O: AktorJobOutput<E> + 'static, E: 'static, L>(
        &self,
        work: impl Future<Output = O> + 'static,
        policy: AktorJob,
        caller: &'static core::panic::Location<'static>,
        save: impl FnOnce(Result<O::Value, E>) -> L + 'static,
    ) where
        O::Value: 'static,
    {
        let output = move |owner: &Completed, returned: Returned<O::Value, E>| match returned {
            Ok(value) => drop(save(Ok(value))),
            Err((data, failure)) => drop(owner.record_keeping(failure, move || save(Err(data)))),
        };

        // A work that never finishes leaves its slot empty, `result()` says the runner ended.
        let lost = |_: AktorJobError<E>, _: Option<Delivery>| {};

        self.inner
            .jobs
            .queue_job(work, policy, caller, None, output, lost);
    }
}

impl Jobs {
    pub fn is_open(&self) -> bool {
        #[cfg(feature = "std")]
        return !self.stop.flag.is_stopping();
        #[cfg(not(feature = "std"))]
        self.open.get()
    }

    /// Wakes `event` with this owner's recorder behind it, a panic the caller can't take ends
    /// up in the report.
    pub fn wake(&self, event: &Event) {
        #[cfg(feature = "std")]
        event.notify(|payload| self.save_panic(crate::AktorPhase::Drop, payload));
        #[cfg(not(feature = "std"))]
        event.notify();
    }

    #[cfg(any(aktor_dedicated, feature = "bevy"))]
    pub fn spawn<O: AktorJobOutput<E> + 'static, E: 'static>(
        &self,
        work: impl Future<Output = O> + 'static,
        policy: AktorJob,
        caller: &'static core::panic::Location<'static>,
    ) where
        O::Value: 'static,
    {
        let output = |owner: &Completed, returned: Returned<O::Value, E>| {
            if let Err((_, failure)) = returned {
                owner.record_cause(failure);
            }
        };
        self.queue_job(work, policy, caller, None, output, |_, _| {});
    }

    /// Queues a job. `output` gets what it returned, `lost` hears it was dropped, cut, aborted
    /// or panicked, which is already recorded by then. A job with a receipt stops being polled
    /// once the receipt aborts it.
    fn queue_job<O: AktorJobOutput<E> + 'static, E: 'static>(
        &self,
        job: impl Future<Output = O> + 'static,
        policy: AktorJob,
        caller: &'static core::panic::Location<'static>,
        receipt: Option<Rc<JobState<O::Value, E>>>,
        output: impl FnOnce(&Completed, Returned<O::Value, E>) + 'static,
        lost: impl Fn(AktorJobError<E>, Option<Delivery>) + Clone + 'static,
    ) where
        O::Value: 'static,
    {
        if !self.is_open() {
            drop(job);

            // Handed in during close it's dropped. A must finish job without a receipt still
            // gets its line in the report, nothing else would say it never ran.
            if receipt.is_none() {
                match policy {
                    AktorJob::DropAtStop => {}
                    AktorJob::FinishBeforeEnd => {
                        self.completion.record_background(er_new!(
                            crate::AktorPhase::Background,
                            crate::report::JobRefused::new(caller)
                        ));
                    }
                }
            }
            lost(AktorJobError::Unfinished, None);
            return;
        }

        let owner = self.completion.clone();
        let failed = lost.clone();
        let future = Box::pin(async move {
            let mut job = Box::pin(job);
            let work = poll_fn(move |cx| {
                if receipt.as_ref().is_some_and(|receipt| receipt.stopped(cx)) {
                    return Poll::Ready(None);
                }

                job.as_mut().poll(cx).map(|output| {
                    Some(match output.into_job() {
                        Ok(value) => Ok(value),
                        Err((data, report)) => {
                            Err((data, crate::AktorPhase::Background.er_save("job", report)))
                        }
                    })
                })
            });
            #[cfg(feature = "std")]
            let result = {
                let caught = super::panic::catch_pinned(Box::pin(work), |_, payload, secondary| {
                    if secondary {
                        owner.record_cause(er_new!(
                            crate::AktorPhase::Drop,
                            crate::panic::panic_tree(payload)
                        ));
                    } else {
                        let delivery = owner.record_cause(er_new!(
                            crate::AktorPhase::Background,
                            crate::panic::panic_tree(payload)
                        ));
                        failed(AktorJobError::Unfinished, Some(delivery));
                    }
                })
                .await;
                match caught {
                    Ok(output) => output,
                    Err(payload) => {
                        crate::panic::dispose_with(payload, |payload| {
                            owner.record_cause(er_new!(
                                crate::AktorPhase::Drop,
                                crate::panic::panic_tree(payload)
                            ));
                        });
                        return;
                    }
                }
            };
            #[cfg(not(feature = "std"))]
            let result = work.await;

            match result {
                Some(result) => output(&owner, result),
                None => failed(AktorJobError::Unfinished, None),
            }
        });

        let cut = Box::new(move |loss| lost(AktorJobError::Unfinished, loss));

        self.queued.borrow_mut().push(Work {
            policy,
            future,
            cut: Some(cut),
            caller,
            #[cfg(feature = "std")]
            turn: Default::default(),
        });
        self.wake(&self.closed);
    }
}

impl Drop for Work {
    fn drop(&mut self) {
        if let Some(cancel) = self.cut.take() {
            cancel(None);
        }
    }
}

impl<S> Inner<S> {
    pub fn jobs_finished(&self) -> bool {
        self.jobs.queued.borrow().is_empty()
    }

    pub(in crate::local) fn discard_jobs(&self) {
        let jobs = core::mem::take(&mut *self.jobs.queued.borrow_mut());
        self.dispose_jobs(jobs);
    }

    fn dispose_jobs(&self, jobs: impl IntoIterator<Item = Work>) {
        #[cfg(feature = "std")]
        if let Some(payload) = super::panic::capture_each(
            jobs,
            |mut job| {
                let cut = job.cut.take();
                super::hooks::keep_during(job, || {
                    if let Some(cut) = cut {
                        cut(None);
                    }
                });
            },
            |payload| self.jobs.save_panic(crate::AktorPhase::Drop, payload),
        ) {
            std::panic::resume_unwind(payload);
        }
        #[cfg(not(feature = "std"))]
        for job in jobs {
            drop(job);
        }
    }

    pub(super) fn poll_jobs(&self, cx: &mut Context<'_>) {
        if self.jobs_finished() {
            return;
        }

        let mut jobs = core::mem::take(&mut *self.jobs.queued.borrow_mut());

        let finished = jobs.extract_if(.., |job| {
            if self.cancelled.get() && job.policy == AktorJob::FinishBeforeEnd {
                let error = crate::report::JobCut::new(job.caller);
                let delivery = self
                    .jobs
                    .completion
                    .record_background(er_new!(crate::AktorPhase::Background, error));
                if let Some(cut) = job.cut.take() {
                    cut(Some(delivery));
                }
            } else if self.jobs.is_open() || job.policy == AktorJob::FinishBeforeEnd {
                #[cfg(feature = "std")]
                let polled = crate::turn::poll_turn(
                    cx,
                    core::pin::Pin::new(&mut job.future),
                    &mut job.turn,
                    || !self.jobs.is_open(),
                );
                #[cfg(not(feature = "std"))]
                let polled = job.future.as_mut().poll(cx).map(Some);

                match polled {
                    Poll::Pending => return false,
                    Poll::Ready(Some(())) => {
                        job.cut.take();
                    }
                    // Stuck on an actor that's gone while this one stops, it would never finish.
                    Poll::Ready(None) => {
                        #[cfg(feature = "std")]
                        let delivery = self.jobs.completion.record_background(er_new!(
                            crate::AktorPhase::Background,
                            crate::report::DEPENDENCY_STOPPED
                        ));
                        #[cfg(feature = "std")]
                        if let Some(cut) = job.cut.take() {
                            cut(Some(delivery));
                        }
                    }
                }
            }
            true
        });

        #[cfg(feature = "std")]
        let disposed =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| self.dispose_jobs(finished)));
        #[cfg(not(feature = "std"))]
        self.dispose_jobs(finished);

        let mut queued = self.jobs.queued.borrow_mut();
        if queued.is_empty() {
            *queued = jobs;
        } else {
            queued.append(&mut jobs);
        }
        drop(queued);

        #[cfg(feature = "std")]
        if let Err(payload) = disposed {
            std::panic::resume_unwind(payload);
        }
    }
}

#[cfg(all(test, feature = "tokio", not(target_family = "wasm")))]
mod tests {
    use super::*;

    struct Broken;
    impl Future for Broken {
        type Output = ();

        fn poll(self: core::pin::Pin<&mut Self>, _: &mut Context<'_>) -> Poll<()> {
            panic!("job poll sentinel");
        }
    }
    impl Drop for Broken {
        fn drop(&mut self) {
            panic!("job destructor sentinel");
        }
    }

    #[test]
    fn discard_panicking_jobs() {
        let (handle, owner) = channel::<(), ()>(1).unwrap();
        let completion = handle.owner_completion();
        for _ in 0..2 {
            handle.spawn(Broken, AktorJob::DropAtStop);
        }
        drop(handle.shutdown());

        let panic =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(owner))).unwrap_err();
        assert_eq!(
            panic.downcast_ref::<&str>(),
            Some(&"job destructor sentinel")
        );

        let report = futures_util::FutureExt::now_or_never(completion.into_future())
            .unwrap()
            .unwrap_err()
            .1;
        assert!(report.contains("job destructor sentinel"), "{report}");
    }

    #[test]
    fn reentrant_spawn_order() {
        let (handle, owner) = channel::<(), ()>(1).unwrap();
        let order = Rc::new(RefCell::new(Vec::new()));
        let record = order.clone();
        let mut spawn = Some(handle.clone());
        handle.spawn(
            poll_fn(move |_| {
                if let Some(handle) = spawn.take() {
                    let record = record.clone();
                    handle.spawn(
                        async move { record.borrow_mut().push(1) },
                        AktorJob::DropAtStop,
                    );
                    Poll::Pending
                } else {
                    record.borrow_mut().push(2);
                    Poll::Ready(())
                }
            }),
            AktorJob::DropAtStop,
        );

        let mut cx = Context::from_waker(Waker::noop());
        owner.inner.poll_jobs(&mut cx);
        owner.inner.poll_jobs(&mut cx);
        assert_eq!(*order.borrow(), [1, 2]);
    }

    #[tokio::test]
    async fn job_panics() -> ErTest {
        let executor = tokio::task::LocalSet::new();
        let text = executor
            .run_until(async {
                let (app, _) = crate::aktor_start(crate::AktorSetup {
                    actors: crate::AktorNew {
                        name: "jobs".into(),
                        kind: crate::AktorKind::Local::<clock::Tokio, _, _>(|future| {
                            tokio::task::spawn_local(future);
                            Ok::<_, ((), String)>(())
                        }),
                        start: crate::AktorStart::Ready(async || ()),
                        end: (),
                        hooks: crate::AktorHooks::NONE,
                        capacity: 1,
                    },
                    on_close: |_| {},
                    grace: core::time::Duration::from_secs(1),
                })
                .await
                .er_test()?;

                app.spawn(Broken, AktorJob::FinishBeforeEnd);
                let report = tokio::time::timeout(
                    core::time::Duration::from_secs(2),
                    app.wait_until_closed(),
                )
                .await?;
                ErTest::Ok(report.to_string())
            })
            .await?;
        assert_eq!(text.matches("job poll sentinel").count(), 1);
        assert_eq!(text.matches("job destructor sentinel").count(), 1);
        Ok(())
    }

    #[tokio::test]
    async fn job_outlives_owner() -> ErTest {
        let mut group = AktorGroup::<clock::Tokio>::with_grace(core::time::Duration::from_secs(1));
        let closing = group.listen().er_test()?;
        let (handle, owner) = channel::<(), ()>(1).er_test()?;
        owner.inner.set_group(
            "jobs",
            crate::AktorExecution::Local,
            group.killswitch().into(),
        );
        handle.spawn(Broken, AktorJob::FinishBeforeEnd);
        // The public owner drives and drops its own queue. Only the driver can hold a job
        // separately, so take that job before dropping the last mailbox.
        let mut work = owner.inner.jobs.queued.borrow_mut().pop().unwrap();
        let mailbox = handle.downgrade();
        drop((handle, owner));
        assert!(mailbox.upgrade().is_none());

        work.future.as_mut().await;
        work.cut.take();
        let report = tokio::time::timeout(core::time::Duration::from_secs(2), closing)
            .await?
            .to_string();
        assert_eq!(report.matches("job poll sentinel").count(), 1);
        assert_eq!(report.matches("job destructor sentinel").count(), 1);
        Ok(())
    }
}
