use super::{impls::discard_of, *};
use crate::group::telling;
#[cfg(aktor_browser_threads)]
use crate::threads::LeftThere;
use crate::{
    AktorAt, AktorFailureInput, AktorHow, AktorKillSwitch, AktorWentError,
    lock::lock,
    panic::{caught, drop_error, panic_report},
    report::{NotDone, Panicked, Verdict, text},
    waker::at_hand,
    work::{Fate, GivesUp, TellsEnd, Trouble},
};
use alloc::vec::Vec;
use core::any::{Any, type_name};
use core::sync::atomic::Ordering;
use er::*;

/// Dropping this runs `end` too, so `end` always hears how it went.
pub struct Running {
    ending: Arc<Ending>,
    finished: bool,
}

pub struct Outcome {
    ended: Ended,
    quit: bool,
    dropped: Vec<Panicked>,
}

pub enum Ended {
    Returned(Returned),
    Panicked(Box<dyn Any + Send>),
    #[cfg(any(aktor_dedicated, aktor_browser_threads))]
    Failed(Trouble),
    Left(String),
    Cut(WorkCut),
}

#[derive(Clone, Copy, Er)]
pub enum WorkCut {
    StoppedBeforeItRan,
    #[cfg(any(aktor_tokio, aktor_browser_local))]
    Stopped,
    #[cfg(any(aktor_tokio, aktor_browser_local))]
    StillWorkingAtGrace,
    DependencyClosed,
    RuntimeClosed,
}
impl WorkCut {
    fn result(self, work: &Work) -> Result<(), Trouble> {
        let must_finish = match work.at_stop {
            AktorAtStop::CanBeCut | AktorAtStop::CantStop => false,
            AktorAtStop::MustFinish => true,
        };

        let trouble = match (self, work.fate()) {
            #[cfg(aktor_browser_threads)]
            (_, Some(Fate::StarterCrashed(crash))) => {
                let took = String::from("the browser thread that started it crashed");
                er_new!(work.source(AktorAt::Body), [crash, took])
            }
            #[cfg(any(aktor_tokio, aktor_browser_local))]
            (Self::Stopped, _) => return Ok(()),
            (Self::DependencyClosed | Self::StoppedBeforeItRan, _) if !must_finish => return Ok(()),
            (_, Some(Fate::TooLate)) => {
                er_new!(
                    work.source(AktorAt::Start),
                    "its app or runner was closed already"
                )
            }
            #[cfg(any(aktor_tokio, aktor_browser_local))]
            (Self::StillWorkingAtGrace, None) => {
                er_new!(work.source(AktorAt::Body), NotDone::dropped(work))
            }
            (Self::StoppedBeforeItRan | Self::DependencyClosed | Self::RuntimeClosed, None) => {
                er_new!(work.source(AktorAt::Body), self)
            }
        };
        Err(trouble.er_at(work.caller))
    }
}

struct Told {
    went: AktorWent<Value, Value>,
    failures: Vec<AktorFailureInput>,
    after: Vec<AktorFailureInput>,
}
impl Told {
    fn broke_after(&mut self, work: &Work, trouble: Trouble) {
        let said = text(trouble.er_snapshot());
        let failures = match &mut self.went {
            AktorWent::Done(_) => &mut self.after,
            AktorWent::Stopped => {
                self.went = broken(work, said);
                &mut self.failures
            }
            AktorWent::Failed(_, report)
            | AktorWent::NeverRan(report)
            | AktorWent::Crashed(report)
            | AktorWent::StillRunning(report) => {
                report.push('\n');
                report.push_str(&said);
                &mut self.failures
            }
        };
        failures.push(AktorFailureInput::from_tree(trouble));
    }
}

impl Outcome {
    pub fn new(ended: Ended, quit: bool) -> Self {
        Self {
            ended,
            quit,
            dropped: Vec::new(),
        }
    }

    #[cfg(any(aktor_dedicated, aktor_browser_threads))]
    pub fn failed(trouble: Trouble) -> Self {
        Self::new(Ended::Failed(trouble), false)
    }

    fn left(said: String) -> Self {
        Self::new(Ended::Left(said), false)
    }

    pub fn runtime_closed() -> Self {
        Self::new(Ended::Cut(WorkCut::RuntimeClosed), false)
    }

    pub fn unstarted() -> Self {
        Self::new(Ended::Cut(WorkCut::StoppedBeforeItRan), false)
    }

    #[cfg(aktor_browser_threads)]
    pub(crate) fn left_there(&self) -> LeftThere {
        if !self.dropped.is_empty() {
            return LeftThere::Broken;
        }

        match &self.ended {
            Ended::Returned(Ok(_))
            | Ended::Cut(
                WorkCut::StoppedBeforeItRan | WorkCut::Stopped | WorkCut::DependencyClosed,
            ) => LeftThere::Nothing,
            Ended::Returned(Err(_)) => LeftThere::Failed,
            Ended::Cut(WorkCut::StillWorkingAtGrace | WorkCut::RuntimeClosed)
            | Ended::Panicked(_)
            | Ended::Failed(_)
            | Ended::Left(_) => LeftThere::Broken,
        }
    }

    pub fn drops(&mut self, value: impl Sized) {
        if let Err(panics) = drop_error(value) {
            self.dropped.extend(panics);
        }
    }

    fn told(self, work: &Work) -> Told {
        let mut failures = Vec::new();
        let mut broke = |trouble: Trouble| {
            let said = text(trouble.er_snapshot());
            failures.push(AktorFailureInput::from_tree(trouble));
            broken(work, said)
        };

        let went = match self.ended {
            Ended::Returned(Ok(value)) => AktorWent::Done(value),
            Ended::Returned(Err((error, report))) => {
                let source = work.source(AktorAt::Body);
                let trouble = source.er_save("it returned", report).er_at(work.caller);

                let said = text(trouble.er_snapshot());
                failures.push(AktorFailureInput {
                    tree: trouble,
                    uncounted: self.quit.then_some(crate::Uncounted::WhileClosing),
                    known: Some(Box::new(AktorHow::Failed.into())),
                });
                AktorWent::Failed(error, said)
            }
            Ended::Panicked(payload) => {
                let source = work.source(AktorAt::Body);
                broke(er_new!(source, panic_report(payload)).er_at(work.caller))
            }
            #[cfg(any(aktor_dedicated, aktor_browser_threads))]
            Ended::Failed(trouble) => broke(trouble),
            Ended::Left(said) => match (work.has_run(), work.at_stop) {
                (true, _) => AktorWent::StillRunning(said),
                (false, AktorAtStop::CantStop) => AktorWent::Stopped,
                (false, AktorAtStop::CanBeCut | AktorAtStop::MustFinish) => {
                    AktorWent::NeverRan(said)
                }
            },
            Ended::Cut(cut) => match cut.result(work) {
                Ok(()) => AktorWent::Stopped,
                Err(trouble) => broke(trouble),
            },
        };

        let mut told = Told {
            went,
            failures,
            after: Vec::new(),
        };
        if !self.dropped.is_empty() {
            let source = work.source(AktorAt::Drop);
            let trouble = er_new!(source, self.dropped).er_at(work.caller);
            told.broke_after(work, trouble);
        }

        told
    }
}

pub fn handed_on<Left>() -> bool {
    is_handed_on(type_name::<Left>())
}

fn is_handed_on(left: &str) -> bool {
    fn outer(name: &str) -> &str {
        name.split_once('<').map_or(name, |(outer, _)| outer)
    }

    if outer(left) == outer(type_name::<AktorWent>()) {
        return true;
    }

    // The error of a failed `send` has this type in its name too, so the name also has to start like ours.
    let result = type_name::<Result<Option<()>, ()>>();
    let Some((result, _)) = result.split_once("()") else {
        return false;
    };
    let error = outer(type_name::<AktorWentError>());
    left.starts_with(result) && left.contains(&format!(", ({error}<"))
}

fn broken(work: &Work, report: String) -> AktorWent<Value, Value> {
    if work.has_run() {
        AktorWent::Crashed(report)
    } else {
        AktorWent::NeverRan(report)
    }
}

impl Running {
    pub(super) fn new(work: Arc<Work>, answer: Arc<dyn Answers>, end: End, hands_on: bool) -> Self {
        let ending = Arc::new(Ending {
            work,
            answer,
            end: crate::lock::new(Some(end)),
            body_reported: AtomicBool::new(false),
            hands_on,
        });
        let gives_up: Arc<dyn GivesUp> = ending.clone();
        ending.work.ends_with(Arc::downgrade(&gives_up));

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
            outcome.drops(body);
        }
        self.finish(outcome);
    }

    pub fn finish(self, outcome: Outcome) {
        self.finish_then(outcome, |_| ());
    }

    /// `then` has to run after `end` and before anybody hears that it's over.
    pub fn finish_then(mut self, outcome: Outcome, then: impl FnOnce(bool)) {
        let went_well = self.ending.hear(outcome);
        then(went_well);
        self.finished = true;
    }
}
impl Drop for Running {
    fn drop(&mut self) {
        if self.work().is_settled() {
            return;
        }
        if !self.finished {
            self.ending.hear(Outcome::runtime_closed());
        }

        // A browser thread that trapped can hold an Arc forever.
        #[cfg(target_family = "wasm")]
        self.work().settled();
    }
}
#[cfg(not(target_family = "wasm"))]
impl Drop for Ending {
    fn drop(&mut self) {
        // After a timeout the body can come back while another thread still runs `end`. Both hold this Arc.
        self.work.settled();
    }
}

impl Ending {
    fn hear(&self, outcome: Outcome) -> bool {
        let end = lock(&self.end).take();
        if let Some(end) = end {
            return self.run(end, outcome);
        }

        // The app closed without this one and `end` heard that already, so now only the app can hear the rest.
        let work = &self.work;
        let Told {
            went,
            failures,
            after,
        } = outcome.told(work);
        let failures = failures.into_iter().filter(|failure| tells(work, failure));
        for failure in failures.chain(after) {
            work.tell(failure.tree);
        }
        discard_of(work, went);
        false
    }

    fn run(&self, end: End, outcome: Outcome) -> bool {
        let work = &self.work;
        work.ends();
        let app = work.group();
        // Look before `end` runs. It often closes the app over this very failure, and then the report would have it
        // twice.
        let closing = app.as_ref().is_some_and(AktorKillSwitch::is_closing);
        let asked = work.stop.is_stopping() || closing;
        let quit = outcome.quit;
        let Told {
            went,
            mut failures,
            mut after,
        } = outcome.told(work);
        if let (AktorWent::Done(_), AktorLife::OwnerNeedsIt) = (&went, work.life)
            && !asked
        {
            let source = work.source(AktorAt::Body);
            let trouble = er_new!(source, "it was over and nobody had stopped it");
            after.push(AktorFailureInput::from_tree(trouble.er_at(work.caller)));
        }
        let quit = match &went {
            AktorWent::Stopped => work.closed_by_quit(),
            AktorWent::Failed(..) => quit,
            AktorWent::Done(_)
            | AktorWent::NeverRan(_)
            | AktorWent::Crashed(_)
            | AktorWent::StillRunning(_) => false,
        };

        // Saved before `end` runs, because a crash in there takes `went` with it.
        if let Some(report) = went.report() {
            work.said_last(report);
        }
        let ended = caught(|| work.hearing(|| end(went)));
        if self.body_reported.swap(true, Ordering::Relaxed) {
            failures.clear();
        }

        let went_well = ended.is_ok();
        if let Err(panics) = ended {
            let trouble = er_new!(work.source(AktorAt::End), panics).er_at(work.caller);
            work.said_last(&text(trouble.er_snapshot()));
            after.push(AktorFailureInput::from_tree(trouble));
        }

        let unheard = {
            #[cfg(aktor_dedicated)]
            let _beside = work.stays_beside();
            self.record(app, closing, failures, after, went_well)
        };

        let waits = unheard.is_some();
        if let Some(told) = unheard {
            work.leave_unheard(told);
        }
        self.answer.quits(quit);
        self.answer.told().raise(at_hand);
        if waits {
            work.tells_unless_asked();
        }
        went_well
    }

    fn record(
        &self,
        app: Option<AktorKillSwitch>,
        closing: bool,
        failures: Vec<AktorFailureInput>,
        after: Vec<AktorFailureInput>,
        went_well: bool,
    ) -> Option<telling::Told> {
        let work = &self.work;

        if let (Some(app), AktorLife::EndsOwner | AktorLife::OwnerNeedsIt) = (&app, work.life) {
            if failures.is_empty() && after.is_empty() {
                app.retire_self();
            }
            for failure in failures.into_iter().chain(after) {
                if tells(work, &failure) {
                    app.work_failed(failure);
                }
            }
            return None;
        }

        let unsaved = closing
            && match work.at_stop {
                AktorAtStop::MustFinish => true,
                AktorAtStop::CanBeCut | AktorAtStop::CantStop => false,
            };
        let mut heard = Vec::new();
        for failure in failures {
            let hangs = failure.tree.er_contains::<NotDone>();
            let lost = unsaved && failure.uncounted.is_none();

            match &app {
                Some(app) if hangs => {
                    if work.is_named_now() {
                        app.fail(failure);
                    }
                }
                Some(app) if lost => {
                    app.fail(failure);
                }
                // It ended because somebody quit, that's no news.
                _ if failure.uncounted.is_some() => {}
                _ => heard.push((failure.verdict(), text(failure.tree.er_snapshot()))),
            }
        }

        let lost = if went_well {
            Vec::new()
        } else {
            core::mem::take(&mut heard)
        };
        let after = after
            .iter()
            .map(|failure| (failure.verdict(), text(failure.tree.er_snapshot())));
        if let Some(report) = together(lost.into_iter().chain(after)) {
            work.tells_app(work.told(report));
        }

        // With `|went| went` or its `into_result()` nobody has looked at it yet. Every other `end` had it in its hands.
        if self.hands_on {
            together(heard).map(|report| work.told(report))
        } else {
            None
        }
    }
}

impl GivesUp for Ending {
    fn leave_body(self: Arc<Self>, trouble: Trouble) -> Result<TellsEnd, Trouble> {
        let waits = lock(&self.end).is_some();
        if !waits {
            return Err(trouble);
        }

        let work = &self.work;
        let said = text(trouble.er_snapshot());
        match work.at_stop {
            AktorAtStop::CanBeCut | AktorAtStop::MustFinish if work.is_named_now() => {
                work.tell(trouble);
            }
            AktorAtStop::CanBeCut | AktorAtStop::MustFinish | AktorAtStop::CantStop => {}
        }

        Ok(Box::new(move || {
            // Take `end` only now. A browser thread can trap before we get here, and then `trapped` has to find it.
            let end = lock(&self.end).take();
            let Some(end) = end else {
                return false;
            };

            self.run(end, Outcome::left(said));
            true
        }))
    }

    fn leave_end(&self, trouble: Trouble) {
        // The body's own failure gets told after its `end`. When `end` hangs, only this can still tell it.
        let work = &self.work;
        let said = work.said();
        work.said_last(&text(trouble.er_snapshot()));
        let trouble = if !said.is_empty() && !self.body_reported.swap(true, Ordering::Relaxed) {
            trouble.er_add(said)
        } else {
            trouble
        };
        work.tell(trouble);
    }

    #[cfg(aktor_browser_threads)]
    fn trapped(&self, trouble: Trouble) {
        let end = lock(&self.end).take();
        match end {
            Some(end) => drop(self.run(end, Outcome::failed(trouble))),
            None => self.leave_end(trouble),
        }
        // An `end` that was running never comes back, so wake whoever waits for the result.
        self.answer.told().raise(at_hand);
    }
}

/// The app can give up on it in the same moment, then the report has it already.
fn tells(work: &Work, failure: &AktorFailureInput) -> bool {
    !failure.tree.er_contains::<NotDone>() || work.is_named_now()
}

fn together(said: impl IntoIterator<Item = (Verdict, String)>) -> Option<(Verdict, String)> {
    let mut said = said.into_iter();
    let (verdict, mut report) = said.next()?;

    for (_, line) in said {
        report.push('\n');
        report.push_str(&line);
    }

    Some((verdict, report))
}
