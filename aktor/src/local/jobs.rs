use super::*;
use crate::{
    AktorAt, AktorAtStop, AktorIfItEnds, AktorOutput, AktorRunning, AktorWentError, Delivery,
    message::consumed,
    quit::AktorStop,
    report::{DidntFinish, JobBroke, JobCut, Told},
    room::trim,
    types::{
        JobRules,
        output::{JobFailed, ReturnedErr, returned},
    },
};
#[cfg(feature = "std")]
use crate::{
    local::panic::{PanicSite, poll_and_drop},
    panic::{dispose_with, panics_in},
    turn::Turn,
};
use alloc::{collections::BTreeMap, vec::Vec};
use core::{
    convert::Infallible,
    future::poll_fn,
    pin::Pin,
    task::{Context, ready},
};

trait Answering {
    fn broke(&self, broke: JobBroke, told: Told);
    fn dropped(&self);
}

struct Answers(Rc<dyn Answering>);
impl Drop for Answers {
    fn drop(&mut self) {
        self.0.dropped();
    }
}

#[derive(Default)]
pub(crate) struct ActiveJobs {
    #[cfg(any(aktor_task, aktor_browser_local))]
    entries: crate::lock::Mutex<BTreeMap<u64, Progress>>,
    #[cfg(not(any(aktor_task, aktor_browser_local)))]
    entries: RefCell<BTreeMap<u64, Progress>>,
}

struct Progress {
    rules: JobRules,
    at: AktorAt,
    stopping: Option<crate::AktorInstant>,
    cut: Option<Delivery>,
}

impl Completion {
    fn stop_time(&self) -> crate::AktorInstant {
        #[cfg(any(aktor_task, aktor_browser_local))]
        if let Some((_, _, StopSignal::Native(kill))) = self.group.borrow().as_ref() {
            return kill.stop_time();
        }
        clock::now()
    }
}

impl ActiveJobs {
    fn entries(&self) -> impl core::ops::DerefMut<Target = BTreeMap<u64, Progress>> {
        #[cfg(any(aktor_task, aktor_browser_local))]
        return crate::lock::lock(&self.entries);
        #[cfg(not(any(aktor_task, aktor_browser_local)))]
        self.entries.borrow_mut()
    }

    fn at(&self, id: u64, at: AktorAt) {
        if let Some(job) = self.entries().get_mut(&id) {
            job.at = at;
        }
    }

    pub fn stop(&self) {
        for job in self.entries().values_mut() {
            job.stopping.get_or_insert_with(clock::now);
        }
    }

    fn cut_job(&self, id: u64) -> Option<Delivery> {
        self.entries().get(&id)?.cut.clone()
    }

    #[cfg(any(aktor_task, aktor_browser_local))]
    pub(crate) fn report_cut(
        &self,
        kill: &crate::AktorKillSwitch,
        source: crate::AktorFailureSource<()>,
    ) {
        let unfinished: Vec<_> = self
            .entries()
            .iter()
            .filter(|(_, job)| match job.rules.at_stop {
                AktorAtStop::MustStart | AktorAtStop::MustFinish => job.at != AktorAt::Drop,
                AktorAtStop::CanBeCut | AktorAtStop::CantStop => false,
            })
            .map(|(id, job)| (*id, job.rules.caller))
            .collect();
        for (id, caller) in unfinished {
            let failure = er_new!(source.clone(), JobCut).er_at(caller);
            let failure = crate::AktorFailureInput::from_tree(failure);
            let delivery = kill.record_failure(failure, false, |_| {});

            if let Some(job) = self.entries().get_mut(&id) {
                job.cut = Some(delivery);
            }
        }
    }

    pub(crate) fn running(&self, name: &str) -> Vec<AktorRunning> {
        self.entries()
            .values()
            .map(|job| AktorRunning {
                name: name.into(),
                what: crate::AktorWhat::Job,
                line: Some(job.rules.caller),
                at: job.at,
                stopping: job.stopping,
                at_stop: Some(job.rules.at_stop),
            })
            .collect()
    }
}

struct Active {
    id: u64,
    owner: Rc<Completion>,
}

impl Drop for Active {
    fn drop(&mut self) {
        self.owner.jobs.entries().remove(&self.id);
    }
}

pub(super) struct Work {
    rules: JobRules,
    from: JobFrom,
    future: LocalFuture<'static, ()>,
    // Drop after the future or we wake the waiter before the job's destructor runs.
    answer: Option<Answers>,
    #[cfg(feature = "std")]
    turn: Turn,
    // Drop `active` last so `running()` lists the job if a destructor hangs.
    active: Active,
}

#[derive(Clone, Copy)]
pub enum JobFrom {
    Member,
    Interval,
    #[cfg(aktor_browser_local)]
    Runner,
}

enum JobResult<T, E> {
    Returned(T),
    Failed {
        error: E,
        report: String,
        told: Told,
    },
    Broke(JobBroke, Told),
    Stopped,
    Taken,
}

/// The result of a job on this thread. Await the answer or call [`try_take`](Self::try_take).
pub struct AktorLocalAnswer<T, E = Infallible>(Rc<JobState<T, E>>);

struct JobState<T, E> {
    rules: JobRules,
    result: RefCell<Option<JobResult<T, E>>>,
    joiner: RefCell<StoredWaker>,
    done: Cell<bool>,
    started: Cell<bool>,
    unanswered: Cell<bool>,
    aborted: Cell<bool>,
    job: RefCell<StoredWaker>,
    id: u64,
    owner: Rc<Completion>,
}

impl<T, E> JobState<T, E> {
    fn finish(&self, result: JobResult<T, E>) {
        if self.result.borrow().is_some() {
            return self.tell_app(result);
        }
        if self.unanswered.get() {
            *self.result.borrow_mut() = Some(JobResult::Taken);
            return self.tell_app(result);
        }
        *self.result.borrow_mut() = Some(result);
    }

    fn tell_app(&self, unread: JobResult<T, E>) {
        match unread {
            JobResult::Failed { told, .. } | JobResult::Broke(_, told) => self.owner.tell_app(told),
            JobResult::Returned(_) | JobResult::Stopped | JobResult::Taken => {}
        }
    }

    fn wake(&self, waiting: &RefCell<StoredWaker>) {
        waiting.take().wake(|payload| self.owner.caught(payload));
    }

    fn stopped(&self, cx: &Context<'_>) -> bool {
        if self.aborted.get() {
            return true;
        }

        event::register(&self.job, cx.waker());
        if self.aborted.get() {
            // Cloning the waker can abort the job.
            drop(self.job.take());
            return true;
        }

        false
    }
}

impl<T, E> Answering for JobState<T, E> {
    fn broke(&self, broke: JobBroke, told: Told) {
        self.finish(JobResult::Broke(broke, told));
    }

    fn dropped(&self) {
        if self.done.get() {
            return;
        }

        if self.result.borrow().is_none() {
            let asked = self.aborted.get();
            let lost = JobBroke::dropped(self.rules.at_stop, self.started.get());

            self.finish(match lost.filter(|_| !asked) {
                Some((broke, why)) => {
                    let failure = er_new!(crate::AktorPhase::Background, why);
                    JobResult::Broke(broke, self.owner.job_failed(self.rules, failure))
                }
                None => JobResult::Stopped,
            });
        }

        self.done.set(true);
        drop(self.job.take());
        self.wake(&self.joiner);
    }
}

impl<T, E> AktorLocalAnswer<T, E> {
    /// True after the job's future drops. Stays true after you take the answer.
    pub fn is_finished(&self) -> bool {
        self.0.done.get()
    }

    /// Ask the actor to drop the job without another poll. Await the answer to confirm the job was dropped
    /// or read the result if the job already finished.
    pub fn stop(&self) {
        let state = &self.0;
        if state.aborted.get() || state.result.borrow().is_some() {
            return;
        }

        state.aborted.set(true);
        if let Some(job) = state.owner.jobs.entries().get_mut(&state.id) {
            job.stopping.get_or_insert_with(|| state.owner.stop_time());
        }

        state.wake(&state.job);
    }
}
impl<T, E> Drop for AktorLocalAnswer<T, E> {
    fn drop(&mut self) {
        let state = &self.0;
        drop(state.joiner.take());

        state.unanswered.set(true);
        let unread = state.result.borrow_mut().replace(JobResult::Taken);
        match unread {
            Some(unread) => state.tell_app(unread),
            None => *state.result.borrow_mut() = None,
        }
    }
}
impl<T, E: 'static> AktorLocalAnswer<T, E> {
    /// Returns `None` before the job's future drops or if you already took the answer.
    pub fn try_take(&mut self) -> Option<Result<T, (AktorWentError<E>, String)>> {
        let state = &self.0;
        if !state.done.get() {
            return None;
        }

        let result = match state.result.borrow_mut().replace(JobResult::Taken) {
            Some(JobResult::Taken) | None => return None,
            Some(result) => result,
        };
        drop(state.joiner.take());

        Some(match result {
            JobResult::Returned(value) => Ok(value),
            JobResult::Failed { error, report, .. } => Err((AktorWentError::Failed(error), report)),
            JobResult::Broke(broke, told) => Err((broke.error(), told.into_report())),
            JobResult::Stopped => {
                let report = state.owner.job_report(state.rules, AktorStop);
                Err((AktorWentError::Stopped, report))
            }
            JobResult::Taken => consumed(),
        })
    }
}

impl<T, E: 'static> Future for AktorLocalAnswer<T, E> {
    type Output = Result<T, (AktorWentError<E>, String)>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if matches!(*self.0.result.borrow(), Some(JobResult::Taken)) {
            consumed();
        }

        // Register before checking the result because cloning the waker can run the actor and finish the job.
        event::register(&self.0.joiner, cx.waker());
        self.try_take().map_or(Poll::Pending, Poll::Ready)
    }
}

type Returned<T, E> = Result<T, (ReturnedErr<E>, ErTree<crate::AktorPhase>)>;

impl<S: 'static, Role, Member> AktorLocal<S, Role, Member> {
    #[track_caller]
    pub fn spawn<O: AktorOutput<Form> + 'static, Form: 'static>(
        &self,
        job: impl Future<Output = O> + 'static,
        policy: AktorAtStop,
    ) -> AktorLocalAnswer<O::Value, O::Err>
    where
        O::Value: 'static,
        O::Err: 'static,
    {
        let rules = JobRules {
            at_stop: policy,
            if_it_ends: AktorIfItEnds::OwnerGoesOn,
            caller: core::panic::Location::caller(),
        };

        self.admit_job(job, rules, JobFrom::Member)
    }

    pub(crate) fn spawn_interval(&self, timer: LocalFuture<'static, ()>) {
        let rules = JobRules {
            at_stop: AktorAtStop::CanBeCut,
            if_it_ends: AktorIfItEnds::OwnerFails,
            caller: core::panic::Location::caller(),
        };

        self.inner
            .queue_job(timer, rules, JobFrom::Interval, None, |_, _| {});
    }

    pub(crate) fn admit_job<O: AktorOutput<Form> + 'static, Form: 'static>(
        &self,
        job: impl Future<Output = O> + 'static,
        rules: JobRules,
        from: JobFrom,
    ) -> AktorLocalAnswer<O::Value, O::Err>
    where
        O::Value: 'static,
        O::Err: 'static,
    {
        self.inner.admit_job(job, rules, from)
    }
}

impl Shared {
    fn next_job(&self) -> u64 {
        let id = self.next_job.get();
        self.next_job.set(id + 1);
        id
    }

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
    pub fn spawn<O: AktorOutput<Form> + 'static, Form: 'static>(
        &self,
        work: impl Future<Output = O> + 'static,
        rules: JobRules,
    ) where
        O::Value: 'static,
        O::Err: 'static,
    {
        let output = move |owner: &Completion, returned: Returned<O::Value, O::Err>| match returned
        {
            Ok(_) => owner.job_done(rules),
            Err((returned, failure)) => {
                owner.tell_app(owner.job_returned(rules, returned.only_stops, failure));
            }
        };
        self.queue_job(work, rules, JobFrom::Member, None, output);
    }

    fn admit_job<O: AktorOutput<Form> + 'static, Form: 'static>(
        &self,
        job: impl Future<Output = O> + 'static,
        rules: JobRules,
        from: JobFrom,
    ) -> AktorLocalAnswer<O::Value, O::Err>
    where
        O::Value: 'static,
        O::Err: 'static,
    {
        let answer = Rc::new(JobState {
            rules,
            result: RefCell::new(None),
            joiner: RefCell::default(),
            done: Cell::new(false),
            started: Cell::new(false),
            unanswered: Cell::new(false),
            aborted: Cell::new(false),
            job: RefCell::default(),
            id: self.next_job(),
            owner: self.completion.clone(),
        });

        let state = answer.clone();
        let output = move |owner: &Completion, returned: Returned<O::Value, O::Err>| match returned
        {
            Ok(value) => state.finish(JobResult::Returned(value)),
            Err((returned, failure)) => {
                let told = owner.job_returned(rules, returned.only_stops, failure);
                state.finish(JobResult::Failed {
                    error: returned.error,
                    report: returned.report,
                    told,
                });
            }
        };

        self.queue_job(job, rules, from, Some(answer.clone()), output);
        AktorLocalAnswer(answer)
    }

    fn queue_job<O: AktorOutput<Form> + 'static, Form: 'static>(
        &self,
        job: impl Future<Output = O> + 'static,
        rules: JobRules,
        from: JobFrom,
        answer: Option<Rc<JobState<O::Value, O::Err>>>,
        output: impl FnOnce(&Completion, Returned<O::Value, O::Err>) + 'static,
    ) where
        O::Value: 'static,
        O::Err: 'static,
    {
        let runner_closing = match from {
            JobFrom::Member | JobFrom::Interval => false,
            #[cfg(aktor_browser_local)]
            JobFrom::Runner => self.completion.runner_closing(),
        };
        let open = self.is_open();
        let reject = match rules.at_stop {
            AktorAtStop::MustStart | AktorAtStop::MustFinish => {
                self.jobs_closed.get() || self.group_closed()
            }
            AktorAtStop::CanBeCut | AktorAtStop::CantStop => {
                self.jobs_closed.get() || runner_closing || !open || self.completion.is_closing()
            }
        };
        if reject {
            let required = match rules.at_stop {
                AktorAtStop::MustStart | AktorAtStop::MustFinish => true,
                AktorAtStop::CanBeCut | AktorAtStop::CantStop => false,
            };
            if answer.is_none() && required {
                self.completion.refused(rules.caller);
            }

            drop(job);
            if let Some(state) = answer {
                state.dropped();
            }
            return;
        }

        let id = answer
            .as_ref()
            .map_or_else(|| self.next_job(), |state| state.id);
        let owner = self.completion.clone();
        let listed = match from {
            JobFrom::Interval => false,
            JobFrom::Member => true,
            #[cfg(aktor_browser_local)]
            JobFrom::Runner => true,
        };
        if listed {
            owner.jobs.entries().insert(
                id,
                Progress {
                    rules,
                    at: AktorAt::Start,
                    stopping: (!open).then(|| owner.stop_time()),
                    cut: None,
                },
            );
        }

        let active = Active {
            id,
            owner: owner.clone(),
        };

        let answers = answer.clone().map(|state| Answers(state));
        #[cfg(feature = "std")]
        let failed = answer.clone();
        let future = Box::pin(async move {
            let mut job = Box::pin(job);
            let mut output = Some(output);
            let completed = &owner;
            let mut first = true;
            let work = poll_fn(move |cx| {
                if answer.as_ref().is_some_and(|answer| answer.stopped(cx)) {
                    completed.jobs.at(id, AktorAt::Drop);
                    return Poll::Ready(());
                }

                if first {
                    completed.jobs.at(id, AktorAt::Body);
                    if let Some(answer) = &answer {
                        answer.started.set(true);
                    }
                    first = false;
                }

                let result = returned(ready!(job.as_mut().poll(cx))).map_err(|returned| {
                    let failed = JobFailed {
                        error_type: core::any::type_name::<O::Err>(),
                    };
                    let failure = er_new!(
                        crate::AktorPhase::Background,
                        failed
                            .er_save("job error", returned.report.clone())
                            .er_add(DidntFinish::of(rules.at_stop, returned.only_stops))
                            .er_at(rules.caller)
                    );
                    (returned, failure.er_at(rules.caller))
                });

                // Save the result first in case the job panics in Drop.
                let finish = output.take().unwrap_or_else(|| consumed());
                finish(completed, result);
                completed.jobs.at(id, AktorAt::Drop);
                Poll::Ready(())
            });

            #[cfg(feature = "std")]
            {
                let mut work = Some(Box::pin(work));
                let mut report = |site, payload: &Payload| {
                    let phase = match site {
                        PanicSite::Poll => crate::AktorPhase::Background,
                        PanicSite::Drop | PanicSite::SecondaryDrop => crate::AktorPhase::Drop,
                    };
                    let failure = er_new!(phase, panics_in(payload));
                    let told = owner.job_failed(rules, failure);
                    owner.jobs.at(id, AktorAt::Drop);

                    match &failed {
                        Some(state) => state.broke(JobBroke::Crashed, told),
                        None => owner.tell_app(told),
                    }
                };

                if let Err(payload) =
                    poll_fn(move |cx| poll_and_drop(&mut work, cx, &mut report)).await
                {
                    dispose_with(payload, |payload| {
                        let failure = er_new!(crate::AktorPhase::Drop, panics_in(payload));
                        owner.tell_app(owner.job_failed(rules, failure));
                    });
                }
            }
            #[cfg(not(feature = "std"))]
            work.await;
        });

        self.jobs.borrow_mut().push(Work {
            rules,
            from,
            future,
            answer: answers,
            #[cfg(feature = "std")]
            turn: Default::default(),
            active,
        });
        self.wake(&self.closed);
    }
}

impl Drop for Work {
    fn drop(&mut self) {
        self.active.owner.jobs.at(self.active.id, AktorAt::Drop);
    }
}

impl Shared {
    pub fn jobs_finished(&self) -> bool {
        self.jobs.borrow().is_empty()
    }

    pub fn close_jobs_if_idle(&self) -> bool {
        if self.jobs_finished() {
            self.jobs_closed.set(true);
        }
        self.jobs_closed.get()
    }

    pub(in crate::local) fn discard_jobs(&self) {
        self.jobs_closed.set(true);
        let jobs = core::mem::take(&mut *self.jobs.borrow_mut());
        self.dispose_jobs(jobs);
    }

    fn dispose_jobs(&self, jobs: impl IntoIterator<Item = Work>) {
        for mut job in jobs {
            let answer = job.answer.take();
            let panicked = self.drop_caught(job.rules, job);

            match (&answer, panicked) {
                (Some(answer), Some(told)) => answer.0.broke(JobBroke::Crashed, told),
                (None, Some(told)) => self.completion.tell_app(told),
                (_, None) => {}
            }
        }
    }

    fn drop_caught(&self, rules: JobRules, value: impl Sized) -> Option<Told> {
        #[cfg(feature = "std")]
        {
            let payload = crate::panic::catch(|| drop(value)).err()?;
            let owner = &self.completion;
            let failed = |payload: &_| {
                let failure = er_new!(crate::AktorPhase::Drop, panics_in(payload));
                owner.job_failed(rules, failure)
            };

            let told = failed(&payload);
            dispose_with(payload, |payload| owner.tell_app(failed(payload)));
            Some(told)
        }
        #[cfg(not(feature = "std"))]
        {
            let _ = rules;
            drop(value);
            None
        }
    }

    pub(super) fn poll_jobs(&self, cx: &mut Context<'_>) {
        if self.jobs_finished() {
            return;
        }

        let mut jobs = core::mem::take(&mut *self.jobs.borrow_mut());

        let finished = jobs.extract_if(.., |job| {
            let required = matches!(
                job.rules.at_stop,
                AktorAtStop::MustStart | AktorAtStop::MustFinish
            );
            let open = self.is_open();
            let wanted = match job.from {
                JobFrom::Interval => open,
                JobFrom::Member => open && !self.completion.is_closing(),
                #[cfg(aktor_browser_local)]
                JobFrom::Runner => open && !self.completion.is_closing(),
            };
            if self.is_cut() && required {
                let delivery = self
                    .completion
                    .jobs
                    .cut_job(job.active.id)
                    .unwrap_or_else(|| {
                        let failure = er_new!(crate::AktorPhase::Background, JobCut);
                        self.completion
                            .record_background(failure.er_at(job.rules.caller))
                    });
                if let Some(answer) = &job.answer {
                    answer.0.broke(JobBroke::Crashed, Told::Recorded(delivery));
                }
            } else if wanted || required {
                let final_poll = job.rules.at_stop == AktorAtStop::MustStart && !open;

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
                    Poll::Pending if final_poll => {}
                    Poll::Pending => return false,
                    Poll::Ready(Some(())) => {}
                    Poll::Ready(None) if job.rules.at_stop == AktorAtStop::MustFinish => {
                        let failure = er_new!(
                            crate::AktorPhase::Background,
                            crate::report::DEPENDENCY_STOPPED
                        );
                        let delivery = self
                            .completion
                            .record_background(failure.er_at(job.rules.caller));
                        if let Some(answer) = &job.answer {
                            answer.0.broke(JobBroke::Crashed, Told::Recorded(delivery));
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

        trim(&mut jobs);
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
    [T, E] AktorLocalAnswer<T, E> (answer => job: format_args!("{}", answer.0.rules.caller));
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
        owner.inner.poll_jobs(&mut cx);
        owner.inner.poll_jobs(&mut cx);
        assert_eq!(*order.borrow(), [1, 2]);
    }

    #[tokio::test]
    async fn job_outlives_owner() -> ErTest {
        let mut group = AktorGroup::<clock::Tokio>::with_grace(
            crate::AktorLimit::For(core::time::Duration::from_secs(1)),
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
        let report = tokio::time::timeout(core::time::Duration::from_secs(2), closing)
            .await?
            .to_string();
        assert_eq!(report.matches("job poll sentinel").count(), 1);
        assert_eq!(report.matches("job destructor sentinel").count(), 1);
        Ok(())
    }
}
