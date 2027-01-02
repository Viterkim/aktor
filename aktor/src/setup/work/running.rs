use super::{impls::drop_result, *};
#[cfg(aktor_browser_threads)]
use crate::threads::WorkerStatus;
use crate::{
    AktorAt, AktorFailureInput, AktorHow, AktorKillSwitch, Uncounted,
    lock::lock,
    panic::{caught, drop_error, panic_report},
    report::{DidntFinish, NOBODY_STOPPED, NotDone, Panicked, Verdict, text},
    work::{EarlyEndCallback, WorkAbort, WorkFailure},
};
use alloc::vec::Vec;
use core::any::Any;
use core::sync::atomic::Ordering;
use er::*;

pub struct Running {
    ending: Arc<Ending>,
    finished: bool,
}

pub struct Outcome {
    ended: Ended,
    dropped: Vec<Panicked>,
}

pub enum Ended {
    Returned(Returned),
    Panicked(Box<dyn Any + Send>),
    #[cfg(any(aktor_dedicated, aktor_browser_threads))]
    Failed(WorkFailure),
    Abandoned(String),
    Cut(WorkCut),
}

#[derive(Clone, Copy, Er)]
pub enum WorkCut {
    StoppedBeforeItRan,
    Stopped,
    StillWorkingAtGrace,
    DependencyClosed,
    RuntimeClosed,
}
impl WorkCut {
    pub(super) fn after_start(at_stop: AktorAtStop) -> Self {
        match at_stop {
            AktorAtStop::CanBeCut | AktorAtStop::MustStart | AktorAtStop::CantStop => Self::Stopped,
            AktorAtStop::MustFinish => Self::StillWorkingAtGrace,
        }
    }

    fn result(self, work: &Work) -> Result<(), WorkFailure> {
        let failure = match (self, work.abort_reason()) {
            #[cfg(aktor_browser_threads)]
            (_, Some(WorkAbort::StarterCrashed(crash))) => {
                let message = String::from("the browser thread that launched this work crashed");
                er_new!(work.source(AktorAt::Body), [crash, message])
            }
            (Self::Stopped, _) => return Ok(()),
            (Self::DependencyClosed, _) if work.at_stop != AktorAtStop::MustFinish => return Ok(()),
            (Self::StoppedBeforeItRan, _)
                if matches!(work.at_stop, AktorAtStop::CanBeCut | AktorAtStop::CantStop) =>
            {
                return Ok(());
            }
            (_, Some(WorkAbort::OwnerClosed)) => {
                er_new!(
                    work.source(AktorAt::Start),
                    "the app or runner was already closed"
                )
            }
            (Self::StillWorkingAtGrace, None) => {
                er_new!(work.source(AktorAt::Body), NotDone::dropped(work))
            }
            (Self::StoppedBeforeItRan | Self::DependencyClosed | Self::RuntimeClosed, None) => {
                er_new!(work.source(AktorAt::Body), self)
            }
        };
        Err(failure.er_at(work.caller))
    }
}

struct EndReport {
    went: AktorWent<Value, Value>,
    failures: Vec<AktorFailureInput>,
    other_failures: Vec<AktorFailureInput>,
}
impl EndReport {
    fn record_drop_failure(&mut self, work: &Work, failure: WorkFailure) {
        let drop_report = text(failure.er_snapshot());
        let failures = match &mut self.went {
            AktorWent::Done(_) => &mut self.other_failures,
            AktorWent::Stopped => {
                self.went = crash(work, drop_report);
                &mut self.failures
            }
            AktorWent::Failed(_, report)
            | AktorWent::NeverRan(report)
            | AktorWent::Crashed(report)
            | AktorWent::StillRunning(report) => {
                report.text.push('\n');
                report.text.push_str(&drop_report);
                &mut self.failures
            }
        };
        failures.push(AktorFailureInput::from_tree(failure));
    }
}

impl Outcome {
    #[cfg(aktor_dedicated)]
    pub fn reusable(&self) -> bool {
        self.dropped.is_empty()
            && matches!(
                self.ended,
                Ended::Returned(_)
                    | Ended::Cut(
                        WorkCut::StoppedBeforeItRan | WorkCut::Stopped | WorkCut::DependencyClosed
                    )
            )
    }

    pub fn new(ended: Ended) -> Self {
        Self {
            ended,
            dropped: Vec::new(),
        }
    }

    #[cfg(any(aktor_dedicated, aktor_browser_threads))]
    pub fn failed(failure: WorkFailure) -> Self {
        Self::new(Ended::Failed(failure))
    }

    pub fn unstarted() -> Self {
        Self::new(Ended::Cut(WorkCut::StoppedBeforeItRan))
    }

    #[cfg(aktor_browser_threads)]
    pub(crate) fn worker_status(&self) -> WorkerStatus {
        if !self.dropped.is_empty() {
            return WorkerStatus::Broken;
        }

        match &self.ended {
            Ended::Returned(Ok(_))
            | Ended::Cut(
                WorkCut::StoppedBeforeItRan | WorkCut::Stopped | WorkCut::DependencyClosed,
            ) => WorkerStatus::Reusable,
            Ended::Returned(Err(_)) => WorkerStatus::Failed,
            Ended::Cut(WorkCut::StillWorkingAtGrace | WorkCut::RuntimeClosed)
            | Ended::Panicked(_)
            | Ended::Failed(_)
            | Ended::Abandoned(_) => WorkerStatus::Broken,
        }
    }

    pub fn drop_catching(&mut self, value: impl Sized) {
        if let Err(panics) = drop_error(value) {
            self.dropped.extend(panics);
        }
    }

    fn into_report(self, work: &Work) -> EndReport {
        let mut failures = Vec::new();
        let mut record_failure = |failure: WorkFailure| {
            let report = text(failure.er_snapshot());
            failures.push(AktorFailureInput::from_tree(failure));
            crash(work, report)
        };

        let went = match self.ended {
            Ended::Returned(Ok(value)) => AktorWent::Done(value),
            Ended::Returned(Err(ReturnedErr {
                error,
                report,
                only_stops,
            })) => {
                let source = work.source(AktorAt::Body);
                let failure = source
                    .er_save("error from the thread or task", report.clone())
                    .er_add(DidntFinish::of(work.at_stop, only_stops));

                failures.push(AktorFailureInput {
                    tree: failure.er_at(work.caller),
                    uncounted: Uncounted::passed_on(work.at_stop, only_stops, || {
                        work.asked_to_stop()
                    }),
                    known: Some(Box::new(AktorHow::Failed.into())),
                });
                AktorWent::Failed(error, report.into())
            }
            Ended::Panicked(payload) => {
                let source = work.source(AktorAt::Body);
                record_failure(er_new!(source, panic_report(payload)).er_at(work.caller))
            }
            #[cfg(any(aktor_dedicated, aktor_browser_threads))]
            Ended::Failed(failure) => record_failure(failure),
            Ended::Abandoned(report) => match (work.has_run(), work.at_stop) {
                (true, _) => AktorWent::StillRunning(report.into()),
                (false, _) if work.leaves_body() => AktorWent::Stopped,
                (
                    false,
                    AktorAtStop::CanBeCut
                    | AktorAtStop::MustStart
                    | AktorAtStop::MustFinish
                    | AktorAtStop::CantStop,
                ) => AktorWent::NeverRan(report.into()),
            },
            Ended::Cut(cut) => match cut.result(work) {
                Ok(()) => AktorWent::Stopped,
                Err(failure) => record_failure(failure),
            },
        };

        let mut result = EndReport {
            went,
            failures,
            other_failures: Vec::new(),
        };
        if !self.dropped.is_empty() {
            let source = work.source(AktorAt::Drop);
            let failure = er_new!(source, self.dropped).er_at(work.caller);
            result.record_drop_failure(work, failure);
        }

        result
    }
}

fn crash(work: &Work, report: String) -> AktorWent<Value, Value> {
    let report: crate::AktorReport = report.into();
    #[cfg(aktor_browser_threads)]
    let report = match work.worker_crash.get() {
        Some(worker) => crate::AktorReport {
            text: worker.crash.describe(work.id, &report),
            worker: Some(worker.clone()),
        },
        None => report,
    };

    if work.has_run() {
        AktorWent::Crashed(report)
    } else {
        AktorWent::NeverRan(report)
    }
}

impl Running {
    pub fn new(work: Arc<Work>, Finish { end, route }: Finish) -> Self {
        let ending = Arc::new(Ending {
            work,
            route,
            end: crate::lock::new(Some(end)),
            body_reported: AtomicBool::new(false),
        });
        ending.work.set_ending(Arc::downgrade(&ending));

        Self {
            ending,
            finished: false,
        }
    }

    pub fn work(&self) -> &Arc<Work> {
        &self.ending.work
    }

    #[cfg(any(aktor_dedicated, aktor_browser_threads))]
    pub fn never_ran(self, body: impl Sized, mut outcome: Outcome) {
        {
            let _inside = self.work().enter();
            outcome.drop_catching(body);
        }
        self.finish(outcome);
    }

    pub fn finish(self, outcome: Outcome) {
        self.finish_then(outcome, |_| ());
    }

    pub fn finish_then(mut self, outcome: Outcome, then: impl FnOnce(bool)) {
        let end_succeeded = self.ending.finish_body(outcome);
        then(end_succeeded);
        self.finished = true;
    }
}
impl Drop for Running {
    fn drop(&mut self) {
        if self.work().is_settled() {
            return;
        }
        if !self.finished {
            self.ending
                .finish_body(Outcome::new(Ended::Cut(WorkCut::RuntimeClosed)));
        }

        #[cfg(target_family = "wasm")]
        self.work().settled();
    }
}
#[cfg(not(target_family = "wasm"))]
impl Drop for Ending {
    fn drop(&mut self) {
        self.work.settled();
    }
}

impl Ending {
    fn finish_body(&self, outcome: Outcome) -> bool {
        self.work.mark_returned();
        let end = lock(&self.end).take();
        if let Some(end) = end {
            return self.run(end, outcome);
        }

        let work = &self.work;
        let EndReport {
            went,
            failures,
            other_failures,
        } = outcome.into_report(work);

        let failures = failures
            .into_iter()
            .filter(|failure| should_report(work, failure));
        for failure in failures.chain(other_failures) {
            work.report_failure(failure.tree);
        }
        drop_result(work, went);
        false
    }

    fn run(&self, end: End, outcome: Outcome) -> bool {
        let work = &self.work;
        work.mark_end_started();
        let owner = work.group();

        // Check now because `end` can close the app with this same error.
        let closing = owner.as_ref().is_some_and(AktorKillSwitch::is_closing);
        let stop_requested = work.stop.is_stopping() || closing;
        let should_stop_owner = work.should_stop_owner(closing);

        let EndReport {
            went,
            mut failures,
            mut other_failures,
        } = outcome.into_report(work);

        if let (AktorWent::Done(_), AktorIfItEnds::OwnerFails) = (&went, work.if_it_ends)
            && !stop_requested
        {
            let source = work.source(AktorAt::Body);
            let failure = er_new!(source, NOBODY_STOPPED);
            other_failures.push(AktorFailureInput::from_tree(failure.er_at(work.caller)));
        }

        if let Some(report) = went.report() {
            work.append_report(report);
        }

        let ended = caught(|| work.with_callback(|| end(went)));
        if self.body_reported.swap(true, Ordering::Relaxed) {
            failures.clear();
        }

        let end_succeeded = ended.is_ok();
        if let Err(panics) = ended {
            let failure = er_new!(work.source(AktorAt::End), panics).er_at(work.caller);
            work.append_report(&text(failure.er_snapshot()));
            other_failures.push(AktorFailureInput::from_tree(failure));
        }

        let unreported = {
            #[cfg(aktor_dedicated)]
            let _callback = work.enter_callback();
            self.record(
                owner,
                closing,
                should_stop_owner,
                failures,
                other_failures,
                end_succeeded,
            )
        };

        match &self.route {
            Route::Callback => {}
            Route::Join(receiver) if let Some(answer) = receiver.upgrade() => {
                answer.finish(unreported);
            }
            Route::Join(_) | Route::Report => {
                if let Some(report) = unreported {
                    work.report_unread(report);
                }
            }
        }

        end_succeeded
    }

    fn record(
        &self,
        owner: Option<AktorKillSwitch>,
        closing: bool,
        should_stop_owner: bool,
        failures: Vec<AktorFailureInput>,
        other_failures: Vec<AktorFailureInput>,
        end_succeeded: bool,
    ) -> Option<FailureReport> {
        let work = &self.work;

        if let Some(owner) = owner.as_ref().filter(|_| should_stop_owner) {
            if failures.is_empty() && other_failures.is_empty() {
                owner.record_unstarted(&work.name, work.kind);
                owner.retire_self();
            }

            for failure in failures.into_iter().chain(other_failures) {
                if should_report(work, &failure) {
                    work.fail_owner(owner, failure);
                }
            }
            return None;
        }

        let must_finish = closing && work.at_stop == AktorAtStop::MustFinish;
        let mut reports = Vec::new();
        for failure in failures {
            let hangs = failure.tree.er_contains::<NotDone>();

            match &owner {
                Some(owner) if hangs => {
                    if work.mark_timeout() {
                        owner.fail(failure);
                    }
                }
                Some(owner) if must_finish && failure.uncounted.is_none() => {
                    owner.fail(failure);
                }
                _ if failure.uncounted.is_some() => {}
                _ => reports.push((failure.verdict(), text(failure.tree.er_snapshot()))),
            }
        }

        let undelivered = if end_succeeded {
            Vec::new()
        } else {
            core::mem::take(&mut reports)
        };

        let other_failures = other_failures
            .iter()
            .map(|failure| (failure.verdict(), text(failure.tree.er_snapshot())));
        if let Some(report) = combine_reports(undelivered.into_iter().chain(other_failures)) {
            work.report_to_app(work.failure_report(report));
        }

        combine_reports(reports).map(|report| work.failure_report(report))
    }

    pub fn prepare_early_end(
        self: Arc<Self>,
        failure: WorkFailure,
    ) -> Result<EarlyEndCallback, WorkFailure> {
        if lock(&self.end).is_none() {
            return Err(failure);
        }

        let work = &self.work;
        let report = text(failure.er_snapshot());
        if !work.leaves_body() && work.mark_timeout() {
            work.report_failure(failure);
        }

        Ok(Box::new(move || {
            // Keep `end` available for trap handling until this callback runs.
            let end = lock(&self.end).take();
            let Some(end) = end else {
                return false;
            };

            self.run(end, Outcome::new(Ended::Abandoned(report)));
            true
        }))
    }

    pub fn report_end_failure(&self, failure: WorkFailure) {
        let work = &self.work;
        let report = work.report();
        work.append_report(&text(failure.er_snapshot()));
        let failure = if !report.is_empty() && !self.body_reported.swap(true, Ordering::Relaxed) {
            failure.er_add(report)
        } else {
            failure
        };
        #[cfg(aktor_browser_threads)]
        if let Some(worker) = work.worker_crash.get()
            && failure.er_contains::<crate::work::ThreadTrapped>()
            && !work
                .group()
                .is_some_and(|owner| work.should_stop_owner(owner.is_closing()))
        {
            worker.crash.unread(worker.app, work);
            return;
        }

        work.report_failure(failure);
    }

    #[cfg(aktor_browser_threads)]
    pub fn trapped(&self, failure: WorkFailure) {
        let end = lock(&self.end).take();
        match end {
            Some(end) => {
                self.run(end, Outcome::failed(failure));
            }
            None => {
                self.report_end_failure(failure);
                if let Route::Join(receiver) = &self.route
                    && let Some(answer) = receiver.upgrade()
                {
                    answer.finish(None);
                }
            }
        }
    }
}

fn should_report(work: &Work, failure: &AktorFailureInput) -> bool {
    !failure.tree.er_contains::<NotDone>() || work.mark_timeout()
}

fn combine_reports(
    reports: impl IntoIterator<Item = (Verdict, String)>,
) -> Option<(Verdict, String)> {
    let mut reports = reports.into_iter();
    let (verdict, mut report) = reports.next()?;

    for (_, line) in reports {
        report.push('\n');
        report.push_str(&line);
    }

    Some((verdict, report))
}

shows! {
    [] Running;
    [] Outcome;
    [] Ended;
}
