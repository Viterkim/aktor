use super::*;
use crate::{
    AktorAtStop, AktorJobError, AktorJobOutput, Delivery,
    message::consumed,
    report::{JobCut, JobStopped},
    types::output::JobFailed,
};
#[cfg(feature = "std")]
use crate::{
    panic::{dispose_with, panics_in},
    turn::Turn,
};
use core::{
    convert::Infallible,
    future::poll_fn,
    mem,
    pin::Pin,
    task::{Context, ready},
};

type Cut = Box<dyn FnOnce(Option<Delivery>)>;

pub(super) struct Work {
    policy: AktorAtStop,
    future: LocalFuture<'static, ()>,
    cut: Option<Cut>,
    caller: &'static core::panic::Location<'static>,
    #[cfg(feature = "std")]
    turn: Turn,
}

#[derive(Clone, Copy)]
pub enum JobFrom {
    Member,
    #[cfg(aktor_browser_local)]
    Runner,
}

enum JobResult<T, E> {
    Returned(T),
    Failed {
        error: E,
        delivery: Delivery,
        #[cfg(feature = "std")]
        quit: bool,
    },
    Crashed(Delivery),
    Stopped(JobStopped),
    Taken,
}

/// Dropping the receipt leaves the job running on its actor.
pub struct AktorLocalJobReceipt<T, E = Infallible>(Rc<JobState<T, E>>);

struct JobState<T, E> {
    policy: AktorAtStop,
    caller: &'static core::panic::Location<'static>,
    result: RefCell<Option<JobResult<T, E>>>,
    joiner: RefCell<Theirs>,
    aborted: Cell<bool>,
    job: RefCell<Theirs>,
    #[cfg(feature = "std")]
    owner: Rc<Completion>,
}

impl<T, E> JobState<T, E> {
    fn finish(&self, result: JobResult<T, E>) {
        // The joiner's waker can panic after we stored the result, and then we get here again.
        if self.aborted.get() || self.result.borrow().is_some() {
            return;
        }

        self.publish(result);
        drop(self.job.take());
    }

    fn publish(&self, result: JobResult<T, E>) {
        *self.result.borrow_mut() = Some(result);

        self.wake(&self.joiner);
    }

    fn wake(&self, waiting: &RefCell<Theirs>) {
        waiting.take().wake(|payload| {
            #[cfg(feature = "std")]
            self.owner.caught(payload);
            #[cfg(not(feature = "std"))]
            let () = payload;
        });
    }

    fn stopped(&self, cx: &Context<'_>) -> bool {
        if self.aborted.get() {
            return true;
        }

        event::register(&self.job, cx.waker());
        if self.aborted.get() {
            // Cloning the waker can abort the job, before we store the waker.
            drop(self.job.take());
            return true;
        }

        false
    }
}

impl<T, E> AktorLocalJobReceipt<T, E> {
    /// You keep the result if the job already finished. Otherwise you get `AktorJobError::Stopped` when you await it.
    pub fn abort(&self) {
        let state = &self.0;
        if state.aborted.get() || state.result.borrow().is_some() {
            return;
        }

        state.aborted.set(true);

        state.publish(JobResult::Stopped(JobStopped::Aborted));
        state.wake(&state.job);
    }
}
impl<T, E> Drop for AktorLocalJobReceipt<T, E> {
    fn drop(&mut self) {
        drop(self.0.joiner.take());
    }
}
impl<T, E: 'static> Future for AktorLocalJobReceipt<T, E> {
    type Output = Result<T, (AktorJobError<E>, String)>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let state = &self.0;

        // Register before the check, cloning the waker can drive the actor and finish the job.
        event::register(&state.joiner, cx.waker());
        let result = match &mut *state.result.borrow_mut() {
            Some(result) => mem::replace(result, JobResult::Taken),
            None => return Poll::Pending,
        };
        drop(state.joiner.take());

        #[cfg(feature = "std")]
        match &result {
            JobResult::Stopped(_) | JobResult::Crashed(_) => state.owner.mark_quit(),
            JobResult::Failed { quit: true, .. } => Turn::mark_quit(),
            JobResult::Failed { quit: false, .. } | JobResult::Returned(_) | JobResult::Taken => {}
        }

        Poll::Ready(match result {
            JobResult::Returned(value) => Ok(value),
            JobResult::Failed {
                error, delivery, ..
            } => Err((AktorJobError::Failed(error), delivery.report())),
            JobResult::Crashed(delivery) => Err((AktorJobError::Crashed, delivery.report())),
            JobResult::Stopped(reason) => Err(reason.report(state.policy, state.caller)),
            JobResult::Taken => consumed(),
        })
    }
}

type Returned<T, E> = Result<T, (E, ErTree<crate::AktorPhase>)>;

impl<S: 'static, Role, Member> AktorLocal<S, Role, Member> {
    #[track_caller]
    pub fn spawn<O: AktorJobOutput<Form> + 'static, Form: 'static>(
        &self,
        job: impl Future<Output = O> + 'static,
        policy: AktorAtStop,
    ) -> AktorLocalJobReceipt<O::Value, O::Err>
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
        policy: AktorAtStop,
        caller: &'static core::panic::Location<'static>,
        from: JobFrom,
    ) -> AktorLocalJobReceipt<O::Value, O::Err>
    where
        O::Value: 'static,
        O::Err: 'static,
    {
        self.inner.admit_job(job, policy, caller, from)
    }
}

impl Shared {
    pub fn is_open(&self) -> bool {
        #[cfg(feature = "std")]
        return !self.stop.flag.is_stopping() && !self.group_closed();
        #[cfg(not(feature = "std"))]
        self.open.get()
    }

    fn group_closed(&self) -> bool {
        #[cfg(any(aktor_task, aktor_browser_local))]
        if let Some((_, _, StopSignal::Native(group))) = self.completion.group.borrow().as_ref() {
            return group.is_stopping() && group.is_closed();
        }

        false
    }

    pub fn wake(&self, event: &Event) {
        event.notify(|payload| self.caught(payload));
    }

    #[cfg(any(aktor_threads, feature = "bevy"))]
    pub fn spawn<O: AktorJobOutput<Form> + 'static, Form: 'static>(
        &self,
        work: impl Future<Output = O> + 'static,
        policy: AktorAtStop,
        caller: &'static core::panic::Location<'static>,
    ) where
        O::Value: 'static,
        O::Err: 'static,
    {
        let output = |owner: &Completion, returned| {
            if let Err((_, failure)) = returned {
                owner.record_returned(failure);
            }
        };
        self.queue_job(work, policy, caller, JobFrom::Member, None, output);
    }

    fn admit_job<O: AktorJobOutput<Form> + 'static, Form: 'static>(
        &self,
        job: impl Future<Output = O> + 'static,
        policy: AktorAtStop,
        caller: &'static core::panic::Location<'static>,
        from: JobFrom,
    ) -> AktorLocalJobReceipt<O::Value, O::Err>
    where
        O::Value: 'static,
        O::Err: 'static,
    {
        let receipt = Rc::new(JobState {
            policy,
            caller,
            result: RefCell::new(None),
            joiner: RefCell::default(),
            aborted: Cell::new(false),
            job: RefCell::default(),
            #[cfg(feature = "std")]
            owner: self.completion.clone(),
        });

        let state = receipt.clone();
        let output = move |owner: &Completion, returned| match returned {
            Ok(value) => state.finish(JobResult::Returned(value)),
            Err((data, failure)) => {
                let delivery = owner.record_returned(failure);
                state.finish(JobResult::Failed {
                    error: data,
                    delivery,
                    #[cfg(feature = "std")]
                    quit: Turn::got_quit(),
                });
            }
        };

        self.queue_job(job, policy, caller, from, Some(receipt.clone()), output);
        AktorLocalJobReceipt(receipt)
    }

    fn queue_job<O: AktorJobOutput<Form> + 'static, Form: 'static>(
        &self,
        job: impl Future<Output = O> + 'static,
        policy: AktorAtStop,
        caller: &'static core::panic::Location<'static>,
        from: JobFrom,
        receipt: Option<Rc<JobState<O::Value, O::Err>>>,
        output: impl FnOnce(&Completion, Returned<O::Value, O::Err>) + 'static,
    ) where
        O::Value: 'static,
        O::Err: 'static,
    {
        let runner_closing = match from {
            JobFrom::Member => false,
            #[cfg(aktor_browser_local)]
            JobFrom::Runner => self.completion.runner_closing(),
        };
        let too_late = match policy {
            AktorAtStop::MustFinish => self.jobs_over.get() || self.group_closed(),
            AktorAtStop::CanBeCut | AktorAtStop::CantStop => {
                self.jobs_over.get() || runner_closing || !self.is_open()
            }
        };
        if too_late {
            match (receipt, policy) {
                (Some(state), _) => state.finish(JobResult::Stopped(JobStopped::Refused)),
                (None, AktorAtStop::MustFinish) => self.completion.refused(caller),
                (None, AktorAtStop::CanBeCut | AktorAtStop::CantStop) => {}
            }

            drop(job);
            return;
        }

        let owner = self.completion.clone();
        let cut = receipt.clone().map(|state| -> Cut {
            Box::new(move |delivery| {
                state.finish(match delivery {
                    Some(delivery) => JobResult::Crashed(delivery),
                    None => JobResult::Stopped(JobStopped::ActorClosed),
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
                            failed
                                .er_save("what your job returned", report)
                                .er_at(caller)
                        );
                        Err((data, failure.er_at(caller)))
                    }
                };

                // Save the result while the job is still pinned, dropping the job can panic too.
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
                    let failure = er_new!(phase, crate::panic::panics_in(payload));
                    let delivery = owner.record_cause(failure.er_at(caller));
                    if !dropped && let Some(state) = &failed {
                        state.finish(JobResult::Crashed(delivery));
                    }
                })
                .await
            {
                crate::panic::dispose_with(payload, |payload| {
                    let failure =
                        er_new!(crate::AktorPhase::Drop, crate::panic::panics_in(payload));
                    owner.record_cause(failure.er_at(caller));
                });
            }
            #[cfg(not(feature = "std"))]
            work.await;
        });

        self.jobs.borrow_mut().push(Work {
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

impl Shared {
    pub fn jobs_finished(&self) -> bool {
        self.jobs.borrow().is_empty()
    }

    pub fn jobs_over(&self) -> bool {
        if self.jobs_finished() {
            self.jobs_over.set(true);
        }
        self.jobs_over.get()
    }

    pub(in crate::local) fn discard_jobs(&self) {
        self.jobs_over.set(true);
        let jobs = core::mem::take(&mut *self.jobs.borrow_mut());
        self.dispose_jobs(jobs);
    }

    fn dispose_jobs(&self, jobs: impl IntoIterator<Item = Work>) {
        for mut job in jobs {
            let cut = job.cut.take();
            let panicked = self.drop_caught(job.caller, job);

            if let Some(cut) = cut {
                cut(panicked);
            }
        }
    }

    fn drop_caught(
        &self,
        caller: &'static core::panic::Location<'static>,
        value: impl Sized,
    ) -> Option<Delivery> {
        #[cfg(feature = "std")]
        {
            let payload = crate::panic::catch(|| drop(value)).err()?;
            let record = |payload: &_| {
                let failure = er_new!(crate::AktorPhase::Drop, panics_in(payload));
                self.completion.record_background(failure.er_at(caller))
            };

            let delivery = record(&payload);
            dispose_with(payload, |payload| drop(record(payload)));
            Some(delivery)
        }
        #[cfg(not(feature = "std"))]
        {
            let _ = caller;
            drop(value);
            None
        }
    }

    pub(super) fn poll_jobs(&self, cx: &mut Context<'_>, cut: bool) {
        if self.jobs_finished() {
            return;
        }

        let mut jobs = core::mem::take(&mut *self.jobs.borrow_mut());

        let finished = jobs.extract_if(.., |job| {
            if cut && job.policy == AktorAtStop::MustFinish {
                self.completion.cut_call.set(true);
                let grace = self
                    .completion
                    .group
                    .borrow()
                    .as_ref()
                    .map(|(_, _, stop)| stop.grace());
                let failure = er_new!(crate::AktorPhase::Background, JobCut { grace });
                let delivery = self.completion.record_background(failure.er_at(job.caller));
                if let Some(cut) = job.cut.take() {
                    cut(Some(delivery));
                }
            } else if self.is_open() || job.policy == AktorAtStop::MustFinish {
                #[cfg(feature = "std")]
                let polled = crate::turn::poll_turn(
                    cx,
                    core::pin::Pin::new(&mut job.future),
                    &mut job.turn,
                    || self.is_stopping(),
                );
                #[cfg(not(feature = "std"))]
                let polled = super::turn::poll_turn(cx, job.future.as_mut(), || self.is_stopping());

                match polled {
                    Poll::Pending => return false,
                    Poll::Ready(Some(())) => {
                        self.drop_caught(job.caller, job.cut.take());
                    }
                    Poll::Ready(None) if job.policy == AktorAtStop::MustFinish => {
                        let failure = er_new!(
                            crate::AktorPhase::Background,
                            crate::report::DEPENDENCY_STOPPED
                        );
                        let delivery = self.completion.record_background(failure.er_at(job.caller));
                        if let Some(cut) = job.cut.take() {
                            cut(Some(delivery));
                        }
                    }
                    Poll::Ready(None) => {}
                }
            }
            true
        });

        #[cfg(feature = "std")]
        let disposed = crate::panic::catch(|| self.dispose_jobs(finished));
        #[cfg(not(feature = "std"))]
        self.dispose_jobs(finished);

        let mut queued = self.jobs.borrow_mut();
        if queued.is_empty() {
            *queued = jobs;
        } else {
            queued.append(&mut jobs);
        }
        drop(queued);

        #[cfg(feature = "std")]
        if let Err(payload) = disposed {
            crate::panic::resume(payload);
        }
    }
}

shows! {
    [T, E] AktorLocalJobReceipt<T, E> (receipt => job: format_args!("{}", receipt.0.caller));
}

#[cfg(all(test, aktor_tokio))]
mod tests {
    use super::*;
    use alloc::vec::Vec;
    use core::task::Waker;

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
        let (handle, owner) = channel(1, core::num::NonZeroU128::MIN);
        let completion = &handle.inner.completion;

        handle.spawn(Broken("first destructor"), AktorAtStop::CanBeCut);
        handle.spawn(Broken("second destructor"), AktorAtStop::CanBeCut);
        handle.inner.close();

        drop(owner);
        let report = futures_util::FutureExt::now_or_never(completion.observe())
            .unwrap()
            .unwrap_err()
            .1;
        let report = crate::report::text(report);

        for text in ["first destructor", "second destructor"] {
            assert!(report.contains(text), "{report}");
        }
    }

    #[test]
    fn reentrant_spawn_order() {
        let (handle, owner) = channel(1, core::num::NonZeroU128::MIN);
        let order = Rc::new(RefCell::new(Vec::new()));
        let record = order.clone();
        let mut spawn = Some(handle.clone());
        handle.spawn(
            poll_fn(move |_| {
                if let Some(handle) = spawn.take() {
                    let record = record.clone();
                    handle.spawn(
                        async move { record.borrow_mut().push(1) },
                        AktorAtStop::CanBeCut,
                    );
                    Poll::Pending
                } else {
                    record.borrow_mut().push(2);
                    Poll::Ready(())
                }
            }),
            AktorAtStop::CanBeCut,
        );

        let mut cx = Context::from_waker(Waker::noop());
        owner.inner.poll_jobs(&mut cx, false);
        owner.inner.poll_jobs(&mut cx, false);
        assert_eq!(*order.borrow(), [1, 2]);
    }

    #[tokio::test]
    async fn job_outlives_owner() -> ErTest {
        let mut group = AktorGroup::<clock::Tokio>::with_grace(
            core::time::Duration::from_secs(1),
            |_| {},
            core::num::NonZeroU128::MIN,
        );
        let closing = group.listen().er_test()?;
        let (handle, owner) = channel(1, core::num::NonZeroU128::MIN);
        owner.inner.set_group(
            "jobs",
            crate::AktorExecution::Local,
            group.killswitch().into(),
        );
        handle.spawn(Broken("job destructor sentinel"), AktorAtStop::MustFinish);
        let mut work = owner.inner.jobs.borrow_mut().pop().unwrap();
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
