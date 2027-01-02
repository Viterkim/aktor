#[cfg(feature = "local")]
use crate::AktorPhase;
use crate::{
    ActorId, AktorCloseAsync, AktorCloseError, AktorCloseOutput, AktorCloseSync, AktorClosed,
    AktorExecution, AktorFailure, AktorFailureInput, AktorFailureSource, AktorHow, AktorOutcome,
    CloseRecord, FailureId, OwnerExit, RecordedFailure,
    report::{Stored, Verdict, failure_reports, in_aktor},
    start_context::Member,
};
use alloc::{string::String, vec::Vec};
use core::{
    convert::Infallible,
    fmt,
    future::{Future, Ready, ready},
};
use er::*;

#[cfg(aktor_works)]
use crate::setup::work::running::WorkCut;

impl AktorCloseOutput<AktorCloseSync> for () {
    type Future = Ready<()>;

    fn into_shutdown(self) -> Self::Future {
        ready(())
    }
}
impl AktorCloseOutput<AktorCloseSync> for Infallible {
    type Future = Ready<()>;

    fn into_shutdown(self) -> Self::Future {
        match self {}
    }
}
impl<F: Future<Output = ()>> AktorCloseOutput<AktorCloseAsync> for F {
    type Future = F;

    fn into_shutdown(self) -> Self::Future {
        self
    }
}

#[cfg(aktor_works)]
impl AktorFailureSource<()> {
    pub fn work(name: String, kind: AktorExecution, at: crate::AktorAt) -> Self {
        use crate::AktorExecution as Kind;

        match kind {
            Kind::TokioThread | Kind::StdThread | Kind::BrowserThread => {
                Self::Thread { name, kind, at }
            }
            Kind::Task
            | Kind::TokioTask
            | Kind::TokioLocal
            | Kind::Local
            | Kind::BrowserLocal
            | Kind::BrowserShared
            | Kind::BrowserWebWorker
            | Kind::EmbassyLocal
            | Kind::EmbassyCrossCore
            | Kind::BevyLocal
            | Kind::BevyTask
            | Kind::Custom => Self::Task { name, kind, at },
        }
    }
}

impl RecordedFailure {
    pub(crate) fn broke(&self) -> bool {
        self.uncounted.is_none() && self.overdue == crate::Overdue::No
    }

    #[cfg(aktor_works)]
    pub fn is_overdue_work(&self) -> bool {
        let work = match self.source {
            AktorFailureSource::Thread { .. } | AktorFailureSource::Task { .. } => true,
            #[cfg(aktor_dedicated)]
            AktorFailureSource::Runner => false,
            AktorFailureSource::Actor { .. }
            | AktorFailureSource::AppFailed { .. }
            | AktorFailureSource::GroupDriver
            | AktorFailureSource::ShutdownCallback => false,
        };

        work && match self.overdue {
            crate::Overdue::Running | crate::Overdue::Unsaved => true,
            crate::Overdue::No | crate::Overdue::LastInput | crate::Overdue::Dependency => false,
        }
    }

    pub fn notification(&self) -> (AktorFailure, String) {
        use crate::AktorWhat;

        let what = match &self.source {
            AktorFailureSource::Actor { .. } => AktorWhat::Actor,
            #[cfg(aktor_works)]
            AktorFailureSource::Thread { .. } => AktorWhat::Thread,
            #[cfg(any(aktor_works, feature = "local"))]
            AktorFailureSource::Task { .. } => AktorWhat::Task,
            #[cfg(aktor_dedicated)]
            AktorFailureSource::Runner => AktorWhat::Runner,
            AktorFailureSource::AppFailed { .. }
            | AktorFailureSource::GroupDriver
            | AktorFailureSource::ShutdownCallback => AktorWhat::App,
        };
        let name = self.name().cloned().unwrap_or_default();
        let report = self.report();

        (
            AktorFailure::new(name, what, self.line, self.verdict.clone()),
            report,
        )
    }

    pub fn name(&self) -> Option<&String> {
        match &self.source {
            AktorFailureSource::Actor { name, .. } => Some(name),
            #[cfg(aktor_works)]
            AktorFailureSource::Thread { name, .. } => Some(name),
            #[cfg(any(aktor_works, feature = "local"))]
            AktorFailureSource::Task { name, .. } => Some(name),
            #[cfg(aktor_dedicated)]
            AktorFailureSource::Runner => None,
            AktorFailureSource::AppFailed { .. }
            | AktorFailureSource::GroupDriver
            | AktorFailureSource::ShutdownCallback => None,
        }
    }

    pub fn report(&self) -> String {
        self.delivery.report()
    }
}

impl AktorFailureInput {
    pub(crate) fn from_tree(cause: ErTree<AktorFailureSource<()>>) -> Self {
        Self {
            tree: cause,
            uncounted: None,
            known: None,
        }
    }

    pub fn verdict(&self) -> Verdict {
        match &self.known {
            Some(known) => (**known).clone(),
            None => Verdict::of(&self.tree),
        }
    }

    fn with_caller(self, started: Option<ErSrcLocation>) -> Self {
        let caller = match &self.tree.top {
            AktorFailureSource::Actor {
                phase:
                    crate::AktorPhase::Call {
                        caller: Some(caller),
                        ..
                    },
                ..
            } if !in_aktor(caller.file()) => Some(*caller),
            AktorFailureSource::Actor { .. } | AktorFailureSource::ShutdownCallback
                if self
                    .tree
                    .src_location
                    .is_none_or(|line| in_aktor(line.file())) =>
            {
                started
            }
            _ => None,
        };

        match caller {
            Some(caller) => Self {
                tree: self.tree.er_at(caller),
                ..self
            },
            None => self,
        }
    }
}

#[cfg(feature = "local")]
impl AktorFailureInput {
    #[track_caller]
    pub(crate) fn actor(
        name: String,
        kind: AktorExecution,
        phase: AktorPhase,
        cause: ErSnapshot,
    ) -> Self {
        let source = AktorFailureSource::actor((), name, kind, phase);

        Self {
            known: Some(alloc::boxed::Box::new(AktorHow::Failed.into())),
            ..Self::from_tree(source.er_save("startup error", cause))
        }
    }
}

impl crate::InitState {
    pub(crate) fn observed(self, evidence: Self) -> Self {
        use crate::InitState::*;
        match (self, evidence) {
            (Ready, _) | (_, Ready) => Ready,
            (Entered, _) | (_, Entered) => Entered,
            (NeverEntered, _) | (_, NeverEntered) => NeverEntered,
            (Unknown, Unknown) => Unknown,
        }
    }

    #[cfg(aktor_shared_group)]
    pub fn has_end(self) -> bool {
        match self {
            Self::Ready | Self::Unknown => true,
            Self::NeverEntered | Self::Entered => false,
        }
    }
}

impl OwnerExit {
    pub fn settled(self) -> bool {
        match self {
            Self::Released | Self::Terminated | Self::EndNotStarted => true,
            Self::StillRunning | Self::LeftRunning | Self::LeftRunningBeforeEnd => false,
        }
    }
}

impl AktorOutcome {
    pub(crate) fn owner_outcome(&mut self, outcome: crate::OwnerOutcome) {
        self.init = self.init.observed(outcome.init);
        self.owner = Some(crate::AktorOwnerOutcome {
            retirement: outcome.retirement,
            ran_past_grace: self.ran_past_grace() || outcome.ran_past_grace,
        });
    }

    pub fn incomplete_cleanup(&self) -> Option<&'static str> {
        match self.retirement()? {
            OwnerExit::Terminated if self.init == crate::InitState::Ready => {
                Some("Cleanup was interrupted")
            }
            OwnerExit::LeftRunning | OwnerExit::LeftRunningBeforeEnd => Some(match self.kind {
                AktorExecution::TokioThread
                | AktorExecution::StdThread
                | AktorExecution::BrowserThread => "Thread left running at shutdown",
                AktorExecution::BrowserWebWorker => "Worker left running at shutdown",
                _ => "Actor left running at shutdown",
            }),
            OwnerExit::EndNotStarted => Some("Shutdown did not start cleanup"),
            OwnerExit::StillRunning => Some("Cleanup could not be confirmed"),
            OwnerExit::Released | OwnerExit::Terminated => None,
        }
    }

    pub fn missed_cleanup_turn(&self) -> bool {
        self.retirement() == Some(OwnerExit::LeftRunningBeforeEnd) && !self.ran_past_grace()
    }

    pub fn hangs(&self) -> bool {
        self.retirement().is_some_and(|exit| !exit.settled())
    }

    pub fn retirement(&self) -> Option<OwnerExit> {
        self.owner.map(|owner| owner.retirement)
    }

    pub fn ran_past_grace(&self) -> bool {
        self.owner.is_some_and(|owner| owner.ran_past_grace)
    }
}

impl ActorId {
    pub(crate) fn next() -> Self {
        use portable_atomic::{AtomicUsize, Ordering};
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        Self(
            NEXT.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |id| id.checked_add(1))
                .expect("actor IDs exhausted"),
        )
    }
}

#[cfg(aktor_shared_group)]
impl Default for crate::Recorder {
    #[track_caller]
    fn default() -> Self {
        Self::new(FailureId::producer())
    }
}

impl crate::Recorder {
    #[track_caller]
    pub fn new(producer: core::num::NonZeroU128) -> Self {
        let root = ActorId::next();

        Self {
            root,
            producer,
            #[cfg(aktor_shared_group)]
            is_runner: false,
            #[cfg(aktor_shared_group)]
            publication_lost: false,
            #[cfg(aktor_shared_group)]
            forgotten: 0,
            stop_cause: None,
            failures: Vec::new(),
            actors: Vec::new(),
            hanging: Vec::new(),
            started_at: alloc::vec![(root, core::panic::Location::caller())],
            failed_starts: Vec::new(),
        }
    }

    #[cfg(aktor_shared_group)]
    pub fn publication_lost(&mut self) {
        if !self.publication_lost {
            let id = self.record(AktorFailureInput::from_tree(er_new!(
                AktorFailureSource::GroupDriver,
                crate::report::LOST_REPORT
            )));
            self.publication_lost = true;
            self.stop_cause.get_or_insert(crate::StopCause::Failure(id));
        }
    }

    pub(crate) fn snapshot(&self) -> CloseRecord {
        CloseRecord {
            actors: self.actors.clone(),
            failures: self.failures.clone(),
            hanging: self.hanging.clone(),
            #[cfg(aktor_shared_group)]
            forgotten: self.forgotten,
            #[cfg(aktor_shared_group)]
            runner: self.started_line().filter(|_| self.is_runner),
            ended: self.ended(),
        }
    }

    pub fn running(&self, ending: impl Fn(ActorId) -> bool) -> Vec<crate::AktorRunning> {
        use crate::{AktorAt, AktorRunning, AktorWhat, InitState};

        self.actors
            .iter()
            .filter(|actor| actor.hangs())
            .map(|actor| {
                let at = match actor.init {
                    _ if ending(actor.id) => AktorAt::End,
                    InitState::Ready if actor.retirement() == Some(OwnerExit::LeftRunning) => {
                        AktorAt::End
                    }
                    InitState::Ready => AktorAt::Body,
                    InitState::Unknown | InitState::NeverEntered | InitState::Entered => {
                        AktorAt::Start
                    }
                };

                AktorRunning {
                    name: actor.name.clone(),
                    what: AktorWhat::Actor,
                    line: self.start_location(actor.id),
                    at,
                    stopping: actor.stopping,
                    at_stop: None,
                }
            })
            .collect()
    }

    pub fn start_location(&self, actor: ActorId) -> Option<ErSrcLocation> {
        self.started_at
            .iter()
            .find(|(id, _)| *id == actor)
            .map(|(_, line)| *line)
    }

    pub fn started_line(&self) -> Option<ErSrcLocation> {
        self.start_location(self.root)
            .filter(|line| !in_aktor(line.file()))
    }

    fn ended(&self) -> Option<String> {
        use crate::StopCause::*;

        match self.stop_cause? {
            #[cfg(any(
                aktor_dedicated,
                feature = "bevy",
                aktor_browser_local,
                feature = "local"
            ))]
            Retired(id) => self
                .actors
                .iter()
                .find(|actor| actor.id == id)
                .map(|actor| actor.name.clone()),
            Requested | Failure(_) | StartupFailure(_) => None,
        }
    }

    #[track_caller]
    pub fn track_member(&mut self, member: &mut Member) {
        member.root.get_or_insert(member.id);
        member.id = ActorId::next();

        self.started_at
            .push((member.id, core::panic::Location::caller()));
    }

    pub fn register_attempt(&mut self, id: ActorId, name: &str, kind: AktorExecution) {
        let actor = self.attempt(id, name, kind, crate::InitState::Unknown);
        actor.owner = Some(crate::AktorOwnerOutcome {
            retirement: OwnerExit::StillRunning,
            ran_past_grace: false,
        });
    }

    pub fn failed_start_of(&self, id: ActorId) -> Option<FailureId> {
        self.failed_starts
            .iter()
            .find(|(actor, _)| *actor == id)
            .map(|(_, failure)| *failure)
    }

    pub fn start_failed(&mut self, member: Member, failure: FailureId) {
        for id in [member.root, Some(member.id)].into_iter().flatten() {
            if self.failed_start_of(id).is_none() {
                self.failed_starts.push((id, failure));
            }
        }
    }

    pub fn failed_start(&self) -> Option<FailureId> {
        use crate::StopCause::*;

        match self.stop_cause? {
            StartupFailure(id) => Some(id),
            #[cfg(any(
                aktor_threads,
                feature = "bevy",
                aktor_browser_local,
                feature = "local"
            ))]
            Retired(_) => None,
            Requested | Failure(_) => None,
        }
    }

    pub fn was_stopped(&self) -> bool {
        use crate::StopCause::*;

        match self.stop_cause {
            Some(Requested) => true,
            #[cfg(any(
                aktor_threads,
                feature = "bevy",
                aktor_browser_local,
                feature = "local"
            ))]
            Some(Retired(_)) => true,
            Some(Failure(_) | StartupFailure(_)) | None => false,
        }
    }

    #[cfg(aktor_shared_group)]
    pub fn forget_old(&mut self) {
        const KEPT: usize = 64;

        let mut uncounted = self
            .failures
            .iter()
            .enumerate()
            .filter(|(_, failure)| failure.uncounted.is_some());
        let Some((oldest, _)) = uncounted.next() else {
            return;
        };

        if uncounted.count() >= KEPT {
            self.failures.remove(oldest);
            self.forgotten += 1;
        }
    }

    pub(crate) fn failure(&self, id: FailureId) -> Option<&RecordedFailure> {
        self.failures.iter().find(|failure| failure.id == id)
    }

    pub(crate) fn actor_mut(&mut self, id: ActorId) -> Option<&mut AktorOutcome> {
        self.actors.iter_mut().find(|actor| actor.id == id)
    }

    pub(crate) fn attempt(
        &mut self,
        id: ActorId,
        name: &str,
        kind: AktorExecution,
        init: crate::InitState,
    ) -> &mut AktorOutcome {
        if let Some(index) = self.actors.iter().position(|actor| actor.id == id) {
            return &mut self.actors[index];
        }

        self.actors.push_mut(AktorOutcome {
            id,
            name: name.into(),
            kind,
            init,
            owner: None,
            stopping: None,
        })
    }

    pub(crate) fn record_for(
        &mut self,
        actor: crate::ActorId,
        failure: AktorFailureInput,
        closed: bool,
    ) -> (crate::Delivery, Option<RecordedFailure>) {
        let failure = self.failure_record(actor, failure);
        let delivery = failure.delivery.clone();
        if closed {
            let quiet = failure.uncounted == Some(crate::Uncounted::PassedOn);
            return (delivery, (!quiet).then_some(failure));
        }

        if let AktorFailureSource::Actor { name, kind, .. } = &failure.source {
            self.attempt(actor, name, *kind, crate::InitState::Unknown);
        }
        self.failures.push(failure);
        (delivery, None)
    }

    pub fn failure_record(
        &self,
        actor: crate::ActorId,
        failure: AktorFailureInput,
    ) -> RecordedFailure {
        use AktorFailureSource::*;

        let id = FailureId::next(self.producer);
        let uncounted = failure.uncounted;
        let started_by = match failure.tree.top {
            ShutdownCallback => self.root,
            _ => actor,
        };
        let started = self.start_location(started_by);
        let failure = failure.with_caller(started);

        let (source, line) = match failure.tree.top.clone() {
            Actor {
                name, kind, phase, ..
            } => (
                Actor {
                    id: actor,
                    name,
                    kind,
                    phase,
                },
                started,
            ),
            #[cfg(aktor_works)]
            Thread { name, kind, at } => (Thread { name, kind, at }, failure.tree.src_location),
            #[cfg(any(aktor_works, feature = "local"))]
            Task { name, kind, at } => (Task { name, kind, at }, failure.tree.src_location),
            #[cfg(aktor_dedicated)]
            Runner => (Runner, None),
            AppFailed { error_type } => (AppFailed { error_type }, None),
            GroupDriver => (GroupDriver, None),
            ShutdownCallback => (ShutdownCallback, None),
        };

        let overdue = overdue(&failure.tree);
        let verdict = failure.verdict();
        let recorded: Stored<_> = failure.tree.into();

        RecordedFailure {
            id,
            delivery: crate::Delivery::new(id, recorded),
            source,
            line: line.filter(|line| !in_aktor(line.file())),
            uncounted,
            overdue,
            verdict,
        }
    }

    #[cfg(aktor_shared_group)]
    pub(crate) fn record(&mut self, failure: AktorFailureInput) -> crate::FailureId {
        self.record_for(self.root, failure, false).0.0
    }
}

fn overdue(tree: &ErTree<AktorFailureSource<()>>) -> crate::Overdue {
    #[cfg(aktor_works)]
    if let Some(work) = tree.er_find::<crate::report::NotDone>() {
        return match work.at_stop {
            crate::AktorAtStop::CanBeCut
            | crate::AktorAtStop::MustStart
            | crate::AktorAtStop::CantStop => crate::Overdue::Running,
            crate::AktorAtStop::MustFinish => crate::Overdue::Unsaved,
        };
    }
    #[cfg(any(aktor_threads, feature = "bevy", feature = "local"))]
    if tree.er_contains::<crate::report::EndTimeout>() {
        return crate::Overdue::Unsaved;
    }
    #[cfg(any(feature = "local", aktor_dedicated))]
    if tree.er_contains::<crate::report::JobCut>()
        || tree.er_contains::<crate::report::ShutdownCut>()
    {
        return crate::Overdue::Unsaved;
    }
    if tree.er_contains::<crate::report::LastInputLost>() {
        return crate::Overdue::LastInput;
    }
    #[cfg(any(aktor_threads, feature = "bevy", feature = "local"))]
    if tree.er_contains::<crate::report::PushesNeverRan>() {
        return crate::Overdue::LastInput;
    }
    if tree.er_contains::<crate::report::DependencyStopped>() {
        return crate::Overdue::Dependency;
    }
    #[cfg(aktor_works)]
    if let Some(WorkCut::DependencyClosed) = tree.er_find() {
        return crate::Overdue::Dependency;
    }

    crate::Overdue::No
}

fn names<'a>(failures: impl Iterator<Item = &'a RecordedFailure>) -> Vec<&'a str> {
    failures
        .filter_map(|failure| failure.name())
        .map(String::as_str)
        .collect()
}

impl CloseRecord {
    pub fn into_closed(self) -> AktorClosed {
        if !self.failed() {
            return Ok(());
        }

        let error = AktorCloseError {
            still_running: self.hanging(),
            broke: self.broke(),
        };
        Err((error, alloc::format!("{self}")))
    }

    #[cfg(aktor_shared_group)]
    pub fn first_failure(&self) -> (String, Verdict) {
        let first = self
            .failures
            .iter()
            .find(|failure| failure.broke())
            .or_else(|| {
                self.failures
                    .iter()
                    .find(|failure| failure.uncounted.is_none())
            });
        if let Some(first) = first {
            let name = first.name().cloned().unwrap_or_default();
            return (name, first.verdict.clone());
        }

        let mut hanging = self.hanging().into_iter();
        match hanging.next() {
            Some(name) => (name, AktorHow::StillRunning.into()),
            None => (String::new(), AktorHow::Crashed.into()),
        }
    }

    pub fn hanging(&self) -> Vec<String> {
        let actors = self.actors.iter().filter(|actor| actor.hangs());
        let mut names: Vec<_> = actors.map(|actor| actor.name.clone()).collect();
        names.extend(self.hanging.iter().cloned());

        names.sort_unstable();
        names.dedup();
        names
    }

    pub fn broke(&self) -> Vec<String> {
        let mut broke: Vec<_> = self
            .failures
            .iter()
            .filter(|failure| failure.broke())
            .filter_map(RecordedFailure::name)
            .cloned()
            .collect();
        broke.sort_unstable();
        broke.dedup();
        broke
    }

    fn unsaved(&self) -> Vec<&str> {
        let failures = self
            .failures
            .iter()
            .filter(|failure| failure.overdue == crate::Overdue::Unsaved);
        let missed = self.actors.iter().filter(|actor| {
            actor.incomplete_cleanup().is_some()
                && !actor.missed_cleanup_turn()
                && (actor.retirement() != Some(OwnerExit::Terminated) || actor.ran_past_grace())
        });

        let mut names = names(failures);
        names.extend(missed.map(|actor| actor.name.as_str()));
        names.sort_unstable();
        names.dedup();
        names
    }

    fn lost_input(&self, unsaved: &[&str]) -> Vec<&str> {
        let failures = self.failures.iter().filter(|failure| {
            failure.overdue == crate::Overdue::LastInput && failure.uncounted.is_none()
        });

        let mut names = names(failures);
        names.retain(|name| !unsaved.contains(name));
        names.sort_unstable();
        names.dedup();
        names
    }

    pub fn failed(&self) -> bool {
        if !self.hanging.is_empty() {
            return true;
        }
        if self
            .actors
            .iter()
            .any(|actor| actor.incomplete_cleanup().is_some() || actor.ran_past_grace())
        {
            return true;
        }
        self.failures
            .iter()
            .any(|failure| failure.uncounted.is_none())
    }

    pub(crate) fn problems(&self) -> Vec<String> {
        let (uncounted, failed): (Vec<_>, Vec<_>) = self
            .failures
            .iter()
            .partition(|failure| failure.uncounted.is_some());
        let mut problems: Vec<_> = failure_reports(&failed)
            .into_iter()
            .map(|(_, report)| report)
            .collect();

        #[cfg(aktor_works)]
        for name in &self.hanging {
            let recorded = failed
                .iter()
                .any(|failure| failure.is_overdue_work() && failure.name() == Some(name));
            if !recorded {
                problems.push(alloc::format!("Could not confirm that {name} stopped"));
            }
        }

        let skipped: Vec<_> = self
            .actors
            .iter()
            .filter(|actor| actor.missed_cleanup_turn())
            .map(|actor| actor.name.as_str())
            .collect();
        if !skipped.is_empty() {
            let names = skipped.join(", ");
            problems.push(alloc::format!(
                "Shutdown deadline expired before `end` started for {names}"
            ));
        }

        let closed = self
            .actors
            .iter()
            .filter(|actor| !actor.missed_cleanup_turn());
        for actor in closed {
            let name = &actor.name;
            let retirement = actor.retirement();
            if actor.ran_past_grace() {
                let at = match (actor.init, retirement) {
                    (crate::InitState::Entered, _) => " during start",
                    (crate::InitState::Ready, Some(OwnerExit::LeftRunning)) => {
                        " after starting cleanup"
                    }
                    _ => "",
                };
                problems.push(alloc::format!("{name} exceeded its shutdown grace{at}"));
            }

            let missed = retirement == Some(OwnerExit::LeftRunningBeforeEnd);
            if missed {
                problems.push(alloc::format!("Shutdown did not start cleanup for {name}"));
            }

            if let Some(problem) = actor.incomplete_cleanup() {
                let unseen = if missed || retirement == Some(OwnerExit::LeftRunning) {
                    ". Its outcome is unobserved"
                } else {
                    ""
                };
                problems.push(alloc::format!("{problem} for {name}{unseen}"));
            }
        }

        #[cfg(aktor_shared_group)]
        if self.forgotten != 0 {
            problems.push(alloc::format!(
                "Omitted {} older reports excluded from the failure count",
                self.forgotten
            ));
        }

        let uncounted = failure_reports(&uncounted);
        for reason in crate::Uncounted::ALL {
            let mut reports = uncounted
                .iter()
                .filter(|(kind, _)| *kind == Some(*reason))
                .map(|(_, report)| report.clone());

            if let Some(first) = reports.next() {
                problems.push(reason.heading().into());
                problems.push(first);
                problems.extend(reports);
            }
        }

        problems
    }
}

impl fmt::Display for CloseRecord {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(if self.failed() {
            crate::quit::CLOSE_FAILED
        } else {
            "Shutdown complete"
        })?;
        #[cfg(aktor_shared_group)]
        if let Some(line) = self.runner {
            write!(f, " in the runner from {line}")?;
        }

        let unsaved = self.unsaved();
        if !unsaved.is_empty() {
            let names = unsaved.join(", ");
            write!(
                f,
                ", {names} ran out of time and may not have saved everything"
            )?;
        }

        let lost = self.lost_input(&unsaved);
        if !lost.is_empty() {
            write!(f, ", {} may not have saved everything", lost.join(", "))?;
        }

        if let Some(name) = &self.ended {
            write!(f, " after {name} ended")?;
        }
        for problem in self.problems() {
            write!(f, "\n{problem}")?;
        }
        Ok(())
    }
}

impl AktorFailure {
    pub(crate) fn new(
        name: String,
        what: crate::AktorWhat,
        line: Option<&'static core::panic::Location<'static>>,
        verdict: Verdict,
    ) -> Self {
        let Verdict { how, panicked, at } = verdict;

        Self {
            name,
            what,
            how,
            line,
            #[cfg(aktor_instant)]
            at: crate::AktorInstant::now(),
            panicked,
            panicked_at: at,
        }
    }
}

impl fmt::Display for crate::AktorPlace {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}:{}", self.file, self.line, self.column)
    }
}

impl fmt::Display for crate::AktorRunning {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        use crate::{AktorAt, AktorWhat};

        let what = match self.what {
            AktorWhat::Actor => "actor",
            AktorWhat::Job => "job",
            AktorWhat::Thread => "thread",
            AktorWhat::Task => "task",
            AktorWhat::Runner => "runner",
            AktorWhat::CallAfterClose => "call",
            AktorWhat::App => "app",
        };
        let at = match self.at {
            AktorAt::Start => "in its start",
            AktorAt::Body => "in its body",
            AktorAt::OnStop => "in its on_stop",
            AktorAt::Drop => "running destructors",
            AktorAt::End => "in its end",
        };

        write!(f, "{} ({what}", self.name)?;
        if let Some(line) = self.line {
            write!(f, " from {line}")?;
        }
        write!(f, ") {at}")?;

        #[cfg(aktor_instant)]
        if let Some(start) = self.stopping {
            let elapsed = crate::AktorInstant::now().saturating_duration_since(start);
            match elapsed.as_secs() {
                0 => write!(f, ", asked to stop {} ms ago", elapsed.as_millis())?,
                seconds => write!(f, ", asked to stop {seconds} s ago")?,
            }
        }
        #[cfg(not(aktor_instant))]
        if self.stopping.is_some() {
            f.write_str(", asked to stop")?;
        }
        Ok(())
    }
}

#[cfg(feature = "std")]
mod panicked {
    use super::*;
    use crate::{AktorPlace, report::Panicked};

    impl AktorPlace {
        pub(crate) fn of(line: &core::panic::Location<'_>) -> Self {
            Self {
                file: line.file().into(),
                line: line.line(),
                column: line.column(),
            }
        }
    }

    impl fmt::Display for Panicked {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str(&self.text)
        }
    }
    impl core::error::Error for Panicked {}

    impl From<&Panicked> for Verdict {
        fn from(panic: &Panicked) -> Self {
            Self {
                how: AktorHow::Crashed,
                panicked: true,
                at: panic.at.clone(),
            }
        }
    }
    impl Verdict {
        pub fn panicked(panics: &[Panicked]) -> Self {
            match panics.first() {
                Some(first) => first.into(),
                None => AktorHow::Crashed.into(),
            }
        }
    }
}

impl From<AktorHow> for Verdict {
    fn from(how: AktorHow) -> Self {
        Self {
            how,
            panicked: false,
            at: None,
        }
    }
}
impl Verdict {
    pub(crate) fn of(tree: &ErTree<AktorFailureSource<()>>) -> Self {
        #[cfg(feature = "std")]
        if let Some(panic) = tree.er_find::<crate::report::Panicked>() {
            return panic.into();
        }
        #[cfg(aktor_browser_threads)]
        if let Some(trapped) = crate::threads::trap_in(tree) {
            return trapped.into();
        }

        how(tree).into()
    }
}

fn how(tree: &ErTree<AktorFailureSource<()>>) -> AktorHow {
    use crate::{AktorPhase, AktorStartReason, types::output};

    #[cfg(aktor_works)]
    if let Some(work) = tree.er_find::<crate::report::NotDone>() {
        return match work.dropped {
            true => AktorHow::Crashed,
            false => AktorHow::StillRunning,
        };
    }
    #[cfg(any(aktor_threads, feature = "bevy", feature = "local"))]
    {
        use crate::report::{EndTimeout, JobGone, PushesNeverRan};

        match tree.er_find() {
            Some(JobGone::Refused) => return AktorHow::NeverRan,
            Some(JobGone::Lost) => return AktorHow::Crashed,
            #[cfg(any(aktor_threads, feature = "bevy"))]
            Some(JobGone::StillRunning) => return AktorHow::StillRunning,
            None => {}
        }
        if tree.er_contains::<PushesNeverRan>() {
            return AktorHow::NeverRan;
        }
        if tree.er_contains::<output::JobFailed>() {
            return AktorHow::Failed;
        }
        if tree.er_contains::<EndTimeout>() {
            return AktorHow::Crashed;
        }
    }
    #[cfg(any(feature = "local", aktor_dedicated))]
    if tree.er_contains::<crate::report::ShutdownCut>() {
        return AktorHow::Crashed;
    }
    #[cfg(any(aktor_stopping, feature = "local"))]
    if tree.er_contains::<crate::report::DependencyStopped>() {
        return AktorHow::Crashed;
    }

    match &tree.top {
        AktorFailureSource::Actor {
            phase: AktorPhase::Start,
            ..
        } => match tree.er_find() {
            Some(AktorStartReason::Init) => AktorHow::Failed,
            Some(_) | None => AktorHow::NeverRan,
        },
        AktorFailureSource::Actor {
            phase: AktorPhase::End,
            ..
        }
        | AktorFailureSource::AppFailed { .. } => AktorHow::Failed,
        #[cfg(aktor_works)]
        AktorFailureSource::Thread {
            at: crate::AktorAt::Start,
            ..
        } => AktorHow::NeverRan,
        #[cfg(any(aktor_works, feature = "local"))]
        AktorFailureSource::Task {
            at: crate::AktorAt::Start,
            ..
        } => AktorHow::NeverRan,
        _ => AktorHow::Crashed,
    }
}
