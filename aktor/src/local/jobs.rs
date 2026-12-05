use super::*;
use crate::{AktorJob, AktorJobError, AktorJobOutput, Delivery};
use alloc::vec::Vec;
use core::{future::poll_fn, task::Context};

#[derive(Default)]
pub(super) struct Jobs {
    queued: RefCell<Vec<Work>>,
}

struct Work {
    policy: AktorJob,
    future: LocalFuture<'static, ()>,
    cut: Option<Box<dyn FnOnce(Option<Delivery>)>>,
    caller: &'static core::panic::Location<'static>,
}

type JobResult<T, E> = Result<T, (AktorJobError<E>, String)>;

pub struct LocalJob<T, E = ()>(Rc<JobState<T, E>>);

struct JobState<T, E> {
    result: RefCell<Option<Result<T, AktorJobError<E>>>>,
    delivery: RefCell<Option<Delivery>>,
    changed: Event,
}

impl<T, E> JobState<T, E> {
    fn finish(&self, result: Result<T, AktorJobError<E>>, delivery: Option<Delivery>) {
        *self.result.borrow_mut() = Some(result);
        *self.delivery.borrow_mut() = delivery;
        self.changed.notify();
    }
}

impl<T: 'static, E: 'static> IntoFuture for LocalJob<T, E> {
    type Output = JobResult<T, E>;
    type IntoFuture = LocalFuture<'static, Self::Output>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(async move {
            let changed = self.0.changed.listen();
            poll_fn(|cx| {
                changed.register(cx);
                let Some(result) = self.0.result.borrow_mut().take() else {
                    return Poll::Pending;
                };
                Poll::Ready(
                    result.map_err(|error| match self.0.delivery.borrow().as_ref() {
                        Some(delivery) => (error, delivery.report()),
                        None => error.into(),
                    }),
                )
            })
            .await
        })
    }
}

impl<S: 'static, Role, Clock, End, Member> Handle<S, Role, Clock, End, Member> {
    /// Run a job beside this actor's calls. `DropAtStop` jobs are dropped during close
    /// (`AktorJobError::Dropped`); `FinishBeforeEnd` jobs keep running until they finish or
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
        self.admit_job(job, policy, core::panic::Location::caller(), false)
    }

    /// `spawn` for aktor's own callers. `refuse` drops the job like a closed actor would, a
    /// runner hands it in once it's closing.
    pub(crate) fn admit_job<O: AktorJobOutput<E> + 'static, E: 'static>(
        &self,
        job: impl Future<Output = O> + 'static,
        policy: AktorJob,
        caller: &'static core::panic::Location<'static>,
        refuse: bool,
    ) -> LocalJob<O::Value, E>
    where
        O::Value: 'static,
    {
        let inner = &self.inner;
        let receipt = Rc::new(JobState {
            changed: Event::default(),
            result: RefCell::new(None),
            delivery: RefCell::new(None),
        });
        if refuse || !inner.open.get() {
            drop(job);
            receipt.finish(Err(AktorJobError::Dropped), None);
            return LocalJob(receipt);
        }

        let owner = inner.completion.clone();
        let state = receipt.clone();
        let future = Box::pin(async move {
            let mut job = Box::pin(job);
            let work = poll_fn(move |cx| {
                job.as_mut().poll(cx).map(|output| match output.into_job() {
                    Ok(value) => Ok(value),
                    Err((data, report)) => {
                        Err((data, crate::AktorPhase::Background.er_save("job", report)))
                    }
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
                        state.finish(Err(AktorJobError::Failed), Some(delivery));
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
                Ok(value) => state.finish(Ok(value), None),
                Err((data, failure)) => {
                    let delivery = owner.record_cause(failure);
                    let error = AktorJobError::Application(data);
                    state.finish(Err(error), Some(delivery));
                }
            }
        });

        let state = receipt.clone();
        let cut = Box::new(move |loss| state.finish(Err(AktorJobError::Dropped), loss));

        inner.jobs.queued.borrow_mut().push(Work {
            policy,
            future,
            cut: Some(cut),
            caller,
        });
        inner.closed.notify();
        LocalJob(receipt)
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
            |payload| self.save_panic(crate::AktorPhase::Drop, payload),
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
                    .completion
                    .record_cause(er_new!(crate::AktorPhase::Background, error));
                if let Some(cut) = job.cut.take() {
                    cut(Some(delivery));
                }
            } else if self.open.get() || job.policy == AktorJob::FinishBeforeEnd {
                if job.future.as_mut().poll(cx).is_pending() {
                    return false;
                }
                job.cut.take();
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

    #[tokio::test]
    async fn discard_panicking_jobs() {
        for run in [true, false] {
            let (handle, owner) = channel::<(), (), ()>(1).unwrap();
            let completion = owner.completion();
            for _ in 0..2 {
                handle.spawn(Broken, AktorJob::DropAtStop);
            }
            drop(handle.shutdown());

            let panic = if run {
                use futures_util::FutureExt;
                std::panic::AssertUnwindSafe(owner.run((), async |_| Ok(())))
                    .catch_unwind()
                    .await
                    .unwrap_err()
            } else {
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(owner))).unwrap_err()
            };
            assert_eq!(
                panic.downcast_ref::<&str>(),
                Some(&"job destructor sentinel")
            );
            let (_, report) = completion.await.unwrap_err();
            assert!(report.contains("job destructor sentinel"), "{report}");
        }
    }

    #[test]
    fn reentrant_spawn_order() {
        let (handle, owner) = channel::<(), (), ()>(1).unwrap();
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
        let (handle, owner) = channel::<(), (), ()>(1).er_test()?;
        owner.inner.completion.set_group(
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
