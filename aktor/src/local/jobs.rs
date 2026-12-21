use super::*;
use crate::{
    AktorJob, AktorJobError, AktorJobOutput, Delivery, message::consumed, report::JobStopped,
    types::output::JobFailed,
};
use alloc::vec::Vec;
use core::{
    convert::Infallible,
    future::poll_fn,
    pin::Pin,
    task::{Context, ready},
};

pub struct Jobs {
    pub(super) queued: RefCell<Vec<Work>>,
    pub(super) completion: Rc<Completed>,
    pub(super) closed: Event,
    #[cfg(not(feature = "std"))]
    pub(super) open: Cell<bool>,
    #[cfg(feature = "std")]
    pub stop: alloc::sync::Arc<crate::stopping::LocalStop>,
}

type Cut = Box<dyn FnOnce(Option<Delivery>)>;

pub(super) struct Work {
    policy: AktorJob,
    future: LocalFuture<'static, ()>,
    cut: Option<Cut>,
    caller: &'static core::panic::Location<'static>,
    #[cfg(feature = "std")]
    turn: crate::turn::Turn,
}

#[derive(Clone, Copy)]
pub enum JobFrom {
    Member,
    #[cfg(aktor_browser_local)]
    Runner,
}

enum JobResult<T, E> {
    Returned(T),
    Failed(AktorJobError<E>, Delivery),
    Stopped(JobStopped),
}

/// Dropping the receipt leaves the job running on its actor.
pub struct AktorLocalJob<T, E = Infallible>(Rc<JobState<T, E>>);

struct JobState<T, E> {
    caller: &'static core::panic::Location<'static>,
    result: RefCell<Option<JobResult<T, E>>>,
    joiner: RefCell<Option<Waker>>,
    aborted: Cell<bool>,
    job: RefCell<Option<Waker>>,
}

impl<T, E> JobState<T, E> {
    fn finish(&self, result: JobResult<T, E>) {
        // A joiner's waker can panic after we stored the result.
        if self.aborted.get() || self.result.borrow().is_some() {
            return;
        }

        self.publish(result);
    }

    fn publish(&self, result: JobResult<T, E>) {
        *self.result.borrow_mut() = Some(result);

        if let Some(joiner) = self.joiner.take() {
            super::wake(joiner);
        }
    }

    fn stopped(&self, cx: &Context<'_>) -> bool {
        if self.aborted.get() {
            return true;
        }

        event::register(&self.job, cx.waker());
        if self.aborted.get() {
            // The job can be aborted from inside clone, before we store the waker.
            drop(self.job.take());
            return true;
        }

        false
    }
}

struct WakeJob(Option<Waker>);
impl Drop for WakeJob {
    fn drop(&mut self) {
        if let Some(job) = self.0.take() {
            super::wake(job);
        }
    }
}

impl<T, E> AktorLocalJob<T, E> {
    /// You keep the result if the job already finished. Otherwise you get `AktorJobError::Unfinished` when you await it.
    pub fn abort(&self) {
        let state = &self.0;
        if state.aborted.get() || state.result.borrow().is_some() {
            return;
        }

        state.aborted.set(true);

        // A parked job needs its wake even if the joiner's waker panics.
        let _wake = WakeJob(state.job.take());
        state.publish(JobResult::Stopped(JobStopped::Cancelled));
    }
}
impl<T, E: 'static> Future for AktorLocalJob<T, E> {
    type Output = Result<T, (AktorJobError<E>, String)>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let state = &self.0;

        // Registered before the check, cloning the waker can drive the actor and finish the job.
        event::register(&state.joiner, cx.waker());
        let Some(result) = state.result.borrow_mut().take() else {
            return Poll::Pending;
        };

        Poll::Ready(match result {
            JobResult::Returned(value) => Ok(value),
            JobResult::Failed(error, delivery) => Err((error, delivery.report())),
            JobResult::Stopped(reason) => Err(reason.report(state.caller)),
        })
    }
}

type Returned<T, E> = Result<T, (E, ErTree<crate::AktorPhase>)>;

impl<S: 'static, Role, Member> AktorLocal<S, Role, Member> {
    #[track_caller]
    pub fn spawn<O: AktorJobOutput<Form> + 'static, Form: 'static>(
        &self,
        job: impl Future<Output = O> + 'static,
        policy: AktorJob,
    ) -> AktorLocalJob<O::Value, O::Err>
    where
        O::Value: 'static,
        O::Err: 'static,
    {
        self.admit_job(
            job,
            policy,
            core::panic::Location::caller(),
            JobFrom::Member,
        )
    }

    pub(crate) fn admit_job<O: AktorJobOutput<Form> + 'static, Form: 'static>(
        &self,
        job: impl Future<Output = O> + 'static,
        policy: AktorJob,
        caller: &'static core::panic::Location<'static>,
        from: JobFrom,
    ) -> AktorLocalJob<O::Value, O::Err>
    where
        O::Value: 'static,
        O::Err: 'static,
    {
        let receipt = Rc::new(JobState {
            caller,
            result: RefCell::new(None),
            joiner: RefCell::new(None),
            aborted: Cell::new(false),
            job: RefCell::new(None),
        });

        let state = receipt.clone();
        let output = move |owner: &Completed, returned| match returned {
            Ok(value) => state.finish(JobResult::Returned(value)),
            Err((data, failure)) => {
                let delivery = owner.record_cause(failure);
                let error = AktorJobError::Application(data);
                state.finish(JobResult::Failed(error, delivery));
            }
        };

        self.inner
            .jobs
            .queue_job(job, policy, caller, from, Some(receipt.clone()), output);
        AktorLocalJob(receipt)
    }

    #[cfg(aktor_browser_local)]
    pub(crate) fn admit_work<O: AktorJobOutput<Form> + 'static, Form: 'static, L>(
        &self,
        work: impl Future<Output = O> + 'static,
        policy: AktorJob,
        caller: &'static core::panic::Location<'static>,
        save: impl FnOnce(Result<O::Value, O::Err>) -> L + 'static,
    ) where
        O::Value: 'static,
        O::Err: 'static,
    {
        let output = move |owner: &Completed, returned| match returned {
            Ok(value) => drop(save(Ok(value))),
            Err((data, failure)) => drop(owner.record_keeping(failure, move || save(Err(data)))),
        };

        self.inner
            .jobs
            .queue_job(work, policy, caller, JobFrom::Member, None, output);
    }
}

impl Jobs {
    pub fn is_open(&self) -> bool {
        #[cfg(feature = "std")]
        return !self.stop.flag.is_stopping();
        #[cfg(not(feature = "std"))]
        self.open.get()
    }

    pub fn wake(&self, event: &Event) {
        #[cfg(feature = "std")]
        event.notify(|payload| self.save_panic(crate::AktorPhase::Drop, payload));
        #[cfg(not(feature = "std"))]
        event.notify();
    }

    #[cfg(any(aktor_dedicated, feature = "bevy"))]
    pub fn spawn<O: AktorJobOutput<Form> + 'static, Form: 'static>(
        &self,
        work: impl Future<Output = O> + 'static,
        policy: AktorJob,
        caller: &'static core::panic::Location<'static>,
    ) where
        O::Value: 'static,
        O::Err: 'static,
    {
        let output = |owner: &Completed, returned| {
            if let Err((_, failure)) = returned {
                owner.record_cause(failure);
            }
        };
        self.queue_job(work, policy, caller, JobFrom::Member, None, output);
    }

    fn queue_job<O: AktorJobOutput<Form> + 'static, Form: 'static>(
        &self,
        job: impl Future<Output = O> + 'static,
        policy: AktorJob,
        caller: &'static core::panic::Location<'static>,
        from: JobFrom,
        receipt: Option<Rc<JobState<O::Value, O::Err>>>,
        output: impl FnOnce(&Completed, Returned<O::Value, O::Err>) + 'static,
    ) where
        O::Value: 'static,
        O::Err: 'static,
    {
        let runner_closing = match from {
            JobFrom::Member => false,
            #[cfg(aktor_browser_local)]
            JobFrom::Runner => self.completion.runner_closing(),
        };
        if runner_closing || !self.is_open() {
            match (receipt, policy) {
                (Some(state), _) => state.finish(JobResult::Stopped(JobStopped::Refused)),
                (None, AktorJob::FinishBeforeEnd) => self.completion.refused(caller),
                (None, AktorJob::DropAtStop) => {}
            }

            drop(job);
            return;
        }

        let owner = self.completion.clone();
        let cut = receipt.clone().map(|state| -> Cut {
            Box::new(move |delivery| {
                state.finish(match delivery {
                    Some(delivery) => JobResult::Failed(AktorJobError::Unfinished, delivery),
                    None => JobResult::Stopped(JobStopped::Cancelled),
                })
            })
        });
        #[cfg(feature = "std")]
        let failed = receipt.clone();
        let future = Box::pin(async move {
            let mut job = Box::pin(job);
            let mut output = Some(output);
            let completed = &owner;
            let work = poll_fn(move |cx| {
                if receipt.as_ref().is_some_and(|receipt| receipt.stopped(cx)) {
                    return Poll::Ready(());
                }

                let result = match ready!(job.as_mut().poll(cx)).into_job() {
                    Ok(value) => Ok(value),
                    Err((data, report)) => {
                        let failed = JobFailed {
                            error_type: core::any::type_name::<O::Err>(),
                        };
                        let failure = er_new!(
                            crate::AktorPhase::Background,
                            failed.er_save("job", report).er_at(caller)
                        );
                        Err((data, failure.er_at(caller)))
                    }
                };

                // Save the result while the job is still pinned. Dropping it can panic too.
                let finish = output.take().unwrap_or_else(|| consumed());
                finish(completed, result);
                Poll::Ready(())
            });

            #[cfg(feature = "std")]
            if let Err(payload) =
                super::panic::catch_pinned(Box::pin(work), |dropped, payload, _| {
                    let phase = if dropped {
                        crate::AktorPhase::Drop
                    } else {
                        crate::AktorPhase::Background
                    };
                    let failure = er_new!(phase, crate::panic::panic_texts(payload));
                    let delivery = owner.record_cause(failure.er_at(caller));
                    if !dropped && let Some(state) = &failed {
                        state.finish(JobResult::Failed(AktorJobError::Unfinished, delivery));
                    }
                })
                .await
            {
                crate::panic::dispose_with(payload, |payload| {
                    let failure =
                        er_new!(crate::AktorPhase::Drop, crate::panic::panic_texts(payload));
                    owner.record_cause(failure.er_at(caller));
                });
            }
            #[cfg(not(feature = "std"))]
            work.await;
        });

        self.queued.borrow_mut().push(Work {
            policy,
            future,
            cut,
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
                self.jobs.completion.cut_call.set(true);
                let failure = er_new!(crate::AktorPhase::Background, crate::report::JobCut);
                let delivery = self
                    .jobs
                    .completion
                    .record_background(failure.er_at(job.caller));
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
                    Poll::Ready(None) => {
                        #[cfg(feature = "std")]
                        let failure = er_new!(
                            crate::AktorPhase::Background,
                            crate::report::DEPENDENCY_STOPPED
                        );
                        #[cfg(feature = "std")]
                        let delivery = self
                            .jobs
                            .completion
                            .record_background(failure.er_at(job.caller));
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

    struct Broken(&'static str);
    impl Future for Broken {
        type Output = ();

        fn poll(self: core::pin::Pin<&mut Self>, _: &mut Context<'_>) -> Poll<()> {
            panic!("job poll sentinel");
        }
    }
    impl Drop for Broken {
        fn drop(&mut self) {
            std::panic::panic_any(self.0);
        }
    }

    #[test]
    fn discard_panicking_jobs() {
        let (handle, owner) = channel::<()>(1).unwrap();
        let completion = handle.owner_completion();

        handle.spawn(Broken("first destructor"), AktorJob::DropAtStop);
        handle.spawn(Broken("second destructor"), AktorJob::DropAtStop);
        drop(handle.shutdown());

        let panic =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(owner))).unwrap_err();
        assert_eq!(panic.downcast_ref::<&str>(), Some(&"first destructor"));

        let report = futures_util::FutureExt::now_or_never(completion.into_future())
            .unwrap()
            .unwrap_err()
            .1;
        assert!(report.contains("second destructor"), "{report}");
    }

    #[test]
    fn reentrant_spawn_order() {
        let (handle, owner) = channel::<()>(1).unwrap();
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
                let jobs = crate::AktorNew {
                    name: "jobs".into(),
                    kind: crate::AktorKind::Local,
                    start: crate::AktorStart::Ready(async || ()),
                    end: (),
                };
                let app = crate::aktor_main(crate::AktorLocalMainSetup {
                    clock: clock::Tokio,
                    spawn: |future| {
                        tokio::task::spawn_local(future);
                    },
                    start: async |app| app.start(jobs, ()).await,
                    on_close: |_| {},
                    grace: core::time::Duration::from_secs(1),
                })
                .await
                .er_test()?;

                app.spawn(Broken("job destructor sentinel"), AktorJob::FinishBeforeEnd);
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
        let (handle, owner) = channel::<()>(1).er_test()?;
        owner.inner.set_group(
            "jobs",
            crate::AktorExecution::Local,
            group.killswitch().into(),
        );
        handle.spawn(Broken("job destructor sentinel"), AktorJob::FinishBeforeEnd);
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
