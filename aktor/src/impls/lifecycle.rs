#[cfg(any(aktor_shared_group, feature = "local"))]
use crate::AktorExecution;
#[cfg(feature = "local")]
use crate::AktorPhase;
#[cfg(any(aktor_shared_group, feature = "local"))]
use crate::{
    ActorId, AktorFailureInput, AktorFailureSource, AktorOutcome, CloseRecord, FailureId,
    OwnerExit, RecordedFailure,
    report::{Stored, Verdict, failure_reports, in_aktor},
    start_context::Member,
};
#[cfg(any(aktor_shared_group, feature = "local"))]
use crate::{AktorCloseAsync, AktorCloseOutput, AktorCloseSync};
#[cfg(any(aktor_shared_group, feature = "local"))]
use crate::{AktorCloseError, AktorClosed, AktorHow};
#[cfg(any(aktor_shared_group, feature = "local"))]
use alloc::{string::String, vec::Vec};
#[cfg(any(aktor_shared_group, feature = "local"))]
use core::fmt;
#[cfg(any(aktor_shared_group, feature = "local"))]
use core::{
    convert::Infallible,
    future::{Future, Ready, ready},
};
#[cfg(any(aktor_shared_group, feature = "local"))]
use er::*;

#[cfg(aktor_works)]
use crate::setup::work::running::WorkCut;

#[cfg(any(aktor_shared_group, feature = "local"))]
impl AktorCloseOutput<AktorCloseSync> for () {
    type Future = Ready<()>;

    fn into_shutdown(self) -> Self::Future {
        ready(())
    }
}
#[cfg(any(aktor_shared_group, feature = "local"))]
impl AktorCloseOutput<AktorCloseSync> for Infallible {
    type Future = Ready<()>;

    fn into_shutdown(self) -> Self::Future {
        match self {}
    }
}
#[cfg(any(aktor_shared_group, feature = "local"))]
impl<F: Future<Output = ()>> AktorCloseOutput<AktorCloseAsync> for F {
    type Future = F;

    fn into_shutdown(self) -> Self::Future {
        self
    }
}

#[cfg(aktor_works)]
impl AktorFailureSource<()> {
    pub fn work(name: String, kind: crate::AktorExecution, at: crate::AktorAt) -> Self {
        use crate::AktorExecution as Kind;

        match kind {
            Kind::TokioThread | Kind::StdThread | Kind::BrowserThread => {
                Self::Thread { name, kind, at }
            }
            Kind::TokioTask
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

#[cfg(any(aktor_shared_group, feature = "local"))]
impl crate::RecordedFailure {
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

    pub fn told(&self) -> (crate::AktorFailure, String) {
        use crate::AktorWhat;

        let what = match &self.source {
            AktorFailureSource::Actor { .. } => AktorWhat::Actor,
            #[cfg(aktor_works)]
            AktorFailureSource::Thread { .. } => AktorWhat::Thread,
            #[cfg(aktor_works)]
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
            crate::AktorFailure::new(name, what, None, self.verdict.clone()),
            report,
        )
    }

    pub fn name(&self) -> Option<&String> {
        match &self.source {
            AktorFailureSource::Actor { name, .. } => Some(name),
            #[cfg(aktor_works)]
            AktorFailureSource::Thread { name, .. } | AktorFailureSource::Task { name, .. } => {
                Some(name)
            }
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

#[cfg(any(aktor_shared_group, feature = "local"))]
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
            ..Self::from_tree(source.er_save("why it didn't start", cause))
        }
    }
}

#[cfg(any(aktor_shared_group, feature = "local"))]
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

#[cfg(any(aktor_shared_group, feature = "local"))]
impl OwnerExit {
    pub fn settled(self) -> bool {
        match self {
            Self::Released | Self::Terminated | Self::EndNotStarted => true,
            Self::StillRunning | Self::LeftRunning | Self::LeftRunningBeforeEnd => false,
        }
    }
}

#[cfg(any(aktor_shared_group, feature = "local"))]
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

#[cfg(any(aktor_shared_group, feature = "local"))]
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

#[cfg(any(aktor_shared_group, feature = "local"))]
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
    pub fn set_exit(&mut self, id: ActorId, exit: OwnerExit) {
        if let Some(actor) = self.actor_mut(id)
            && let Some(owner) = &mut actor.owner
        {
            owner.retirement = exit;
        }
    }

    pub fn past_grace(&mut self, id: ActorId) {
        if let Some(owner) = self.actor_mut(id).and_then(|actor| actor.owner.as_mut()) {
            owner.ran_past_grace = true;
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

    #[cfg(aktor_shared_group)]
    pub fn started_line(&self) -> Option<ErSrcLocation> {
        let mut started = self.started_at.iter();
        let (_, line) = started.find(|(id, _)| *id == self.root)?;

        (!in_aktor(line.file())).then_some(*line)
    }

    fn ended(&self) -> Option<String> {
        use crate::StopCause::*;

        match self.stop_cause? {
            #[cfg(any(aktor_dedicated, feature = "bevy", aktor_browser_local))]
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
        let mut failed = self.failed_starts.iter();
        failed.find(|(who, _)| *who == id).map(|(_, over)| *over)
    }

    pub fn start_failed(&mut self, member: Member, over: FailureId) {
        for id in [member.root, Some(member.id)].into_iter().flatten() {
            if self.failed_start_of(id).is_none() {
                self.failed_starts.push((id, over));
            }
        }
    }

    pub fn failed_start(&self) -> Option<FailureId> {
        use crate::StopCause::*;

        match self.stop_cause? {
            StartupFailure(id) => Some(id),
            #[cfg(any(aktor_threads, feature = "bevy", aktor_browser_local))]
            Retired(_) => None,
            Requested | Failure(_) => None,
        }
    }

    pub fn was_stopped(&self) -> bool {
        use crate::StopCause::*;

        match self.stop_cause {
            Some(Requested) => true,
            #[cfg(any(aktor_threads, feature = "bevy", aktor_browser_local))]
            Some(Retired(_)) => true,
            Some(Failure(_) | StartupFailure(_)) | None => false,
        }
    }

    #[cfg(aktor_shared_group)]
    pub fn forget_old(&mut self) {
        const KEPT: usize = 64;

        let mut uncounted = self.failures.iter().enumerate();
        let oldest = uncounted.find(|(_, failure)| failure.uncounted.is_some());
        let Some((oldest, _)) = oldest else {
            return;
        };
        if self
            .failures
            .iter()
            .filter(|failure| failure.uncounted.is_some())
            .count()
            > KEPT
        {
            self.failures.remove(oldest);
            self.forgotten += 1;
        }
    }

    #[cfg(aktor_shared_group)]
    pub fn failed(&self) -> bool {
        self.failures
            .iter()
            .any(|failure| failure.uncounted.is_none())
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
        })
    }

    pub(crate) fn record_for(
        &mut self,
        actor: crate::ActorId,
        failure: AktorFailureInput,
    ) -> crate::Delivery {
        let failure = self.failure_record(actor, failure);
        if let AktorFailureSource::Actor { name, kind, .. } = &failure.source {
            self.attempt(actor, name, *kind, crate::InitState::Unknown);
        }

        let delivery = failure.delivery.clone();
        self.failures.push(failure);
        delivery
    }

    pub fn failure_record(
        &self,
        actor: crate::ActorId,
        failure: AktorFailureInput,
    ) -> RecordedFailure {
        let id = FailureId::next(self.producer);
        let uncounted = match failure.tree.top {
            // In a runner this is what `start` returned. Its `Tell` still needs the error when the app quit first.
            #[cfg(aktor_shared_group)]
            AktorFailureSource::AppFailed { .. } if self.is_runner => None,
            AktorFailureSource::AppFailed { .. } => {
                let asked = self.stop_cause == Some(crate::StopCause::Requested);
                asked.then_some(crate::Uncounted::WhileClosing)
            }
            _ => failure.uncounted,
        };
        let started_by = match failure.tree.top {
            AktorFailureSource::ShutdownCallback => self.root,
            AktorFailureSource::Actor { .. }
            | AktorFailureSource::AppFailed { .. }
            | AktorFailureSource::GroupDriver => actor,
            #[cfg(aktor_works)]
            AktorFailureSource::Thread { .. } | AktorFailureSource::Task { .. } => actor,
            #[cfg(aktor_dedicated)]
            AktorFailureSource::Runner => actor,
        };
        let started = self.started_at.iter().find(|(id, _)| *id == started_by);
        let failure = failure.with_caller(started.map(|(_, line)| *line));
        let source = failure.tree.top.clone();
        let overdue = overdue(&failure.tree);
        let verdict = failure.verdict();
        let recorded: Stored<_> = failure.tree.into();
        let source = match source {
            AktorFailureSource::Actor {
                name, kind, phase, ..
            } => AktorFailureSource::Actor {
                id: actor,
                name,
                kind,
                phase,
            },
            #[cfg(aktor_works)]
            AktorFailureSource::Thread { name, kind, at } => {
                AktorFailureSource::Thread { name, kind, at }
            }
            #[cfg(aktor_works)]
            AktorFailureSource::Task { name, kind, at } => {
                AktorFailureSource::Task { name, kind, at }
            }
            #[cfg(aktor_dedicated)]
            AktorFailureSource::Runner => AktorFailureSource::Runner,
            AktorFailureSource::AppFailed { error_type } => {
                AktorFailureSource::AppFailed { error_type }
            }
            AktorFailureSource::GroupDriver => AktorFailureSource::GroupDriver,
            AktorFailureSource::ShutdownCallback => AktorFailureSource::ShutdownCallback,
        };
        RecordedFailure {
            id,
            delivery: crate::Delivery::new(id, recorded),
            source,
            uncounted,
            overdue,
            verdict,
        }
    }

    #[cfg(aktor_shared_group)]
    pub(crate) fn record(&mut self, failure: AktorFailureInput) -> crate::FailureId {
        self.record_for(self.root, failure).0
    }
}

#[cfg(any(aktor_shared_group, feature = "local"))]
fn overdue(tree: &ErTree<AktorFailureSource<()>>) -> crate::Overdue {
    #[cfg(aktor_works)]
    if let Some(left) = tree.er_find::<crate::report::NotDone>() {
        return match left.at_stop {
            crate::AktorAtStop::CanBeCut | crate::AktorAtStop::CantStop => crate::Overdue::Running,
            crate::AktorAtStop::MustFinish => crate::Overdue::Unsaved,
        };
    }
    #[cfg(any(aktor_threads, feature = "bevy", feature = "local"))]
    if tree.er_find::<crate::report::EndTimeout>().is_some() {
        return crate::Overdue::Unsaved;
    }
    #[cfg(any(feature = "local", aktor_dedicated))]
    if tree.er_contains::<crate::report::JobCut>()
        || tree.er_contains::<crate::report::ShutdownCut>()
    {
        return crate::Overdue::Unsaved;
    }
    if tree.er_find::<crate::report::LastInputLost>().is_some() {
        return crate::Overdue::LastInput;
    }
    #[cfg(any(aktor_threads, feature = "bevy", feature = "local"))]
    if tree.er_find::<crate::report::PushesNeverRan>().is_some() {
        return crate::Overdue::LastInput;
    }
    if tree.er_find::<crate::report::DependencyStopped>().is_some() {
        return crate::Overdue::Dependency;
    }
    #[cfg(aktor_works)]
    if let Some(WorkCut::DependencyClosed) = tree.er_find() {
        return crate::Overdue::Dependency;
    }

    crate::Overdue::No
}

#[cfg(any(aktor_shared_group, feature = "local"))]
fn names<'a>(failures: impl Iterator<Item = &'a crate::RecordedFailure>) -> Vec<&'a str> {
    failures
        .filter_map(|failure| failure.name())
        .map(String::as_str)
        .collect()
}

#[cfg(any(aktor_shared_group, feature = "local"))]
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
    pub fn first_broke(&self) -> (String, Verdict) {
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

    pub fn after_quit(&self) -> impl Iterator<Item = (crate::AktorFailure, String)> {
        let clean = !self.failed();

        self.failures
            .iter()
            .filter(move |failure| {
                clean && matches!(failure.source, AktorFailureSource::AppFailed { .. })
            })
            .map(RecordedFailure::told)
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
        let mut broke: Vec<_> = names(self.failures.iter().filter(|failure| failure.broke()))
            .into_iter()
            .map(String::from)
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
        // An actor that crashed is `Terminated` too, and that has nothing to do with the time.
        let missed = self.actors.iter().filter(|actor| {
            actor.incomplete_cleanup().is_some()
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
            .any(|actor| actor.incomplete_cleanup().is_some())
        {
            return true;
        }
        self.failures
            .iter()
            .any(|failure| failure.uncounted.is_none())
    }
}

#[cfg(any(aktor_shared_group, feature = "local"))]
impl CloseRecord {
    pub(crate) fn problems(&self) -> Vec<String> {
        let (uncounted, failed): (Vec<_>, Vec<_>) = self
            .failures
            .iter()
            .partition(|failure| failure.uncounted.is_some());
        let mut problems = failure_reports(&failed);

        #[cfg(aktor_works)]
        for name in &self.hanging {
            let named = failed
                .iter()
                .any(|failure| failure.is_overdue_work() && failure.name() == Some(name));
            if !named {
                problems.push(alloc::format!("Could not confirm that {name} stopped"));
            }
        }

        for actor in &self.actors {
            let name = &actor.name;
            if actor.ran_past_grace() {
                problems.push(alloc::format!("{name} exceeded its shutdown grace"));
            }

            let retirement = actor.retirement();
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
                "{} older ones that don't count are left out",
                self.forgotten
            ));
        }
        let uncounted = crate::report::said_once(&uncounted);
        for why in crate::Uncounted::ALL {
            let mut said = uncounted
                .iter()
                .filter(|(for_this, _)| *for_this == Some(*why));
            if let Some((_, first)) = said.next() {
                problems.push(why.heading().into());
                problems.push(first.clone());
                problems.extend(said.map(|(_, report)| report.clone()));
            }
        }

        problems
    }
}

#[cfg(any(aktor_shared_group, feature = "local"))]
impl fmt::Display for CloseRecord {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(if self.failed() {
            "Shutdown failed"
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

#[cfg(any(aktor_shared_group, feature = "local"))]
impl crate::AktorFailure {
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

#[cfg(any(aktor_shared_group, feature = "local"))]
impl fmt::Display for crate::AktorPlace {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}:{}", self.file, self.line, self.column)
    }
}

#[cfg(all(any(aktor_shared_group, feature = "local"), feature = "std"))]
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

#[cfg(any(aktor_shared_group, feature = "local"))]
impl From<AktorHow> for Verdict {
    fn from(how: AktorHow) -> Self {
        Self {
            how,
            panicked: false,
            at: None,
        }
    }
}
#[cfg(any(aktor_shared_group, feature = "local"))]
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

#[cfg(any(aktor_shared_group, feature = "local"))]
fn how(tree: &ErTree<AktorFailureSource<()>>) -> AktorHow {
    use crate::{AktorPhase, AktorStartReason, types::output};

    #[cfg(aktor_works)]
    if let Some(left) = tree.er_find::<crate::report::NotDone>() {
        return match left.is_gone {
            true => AktorHow::Crashed,
            false => AktorHow::StillRunning,
        };
    }
    #[cfg(any(aktor_threads, feature = "bevy", feature = "local"))]
    {
        use crate::report::{EndTimeout, JobStopped, PushesNeverRan};

        if let Some(JobStopped::Refused) = tree.er_find() {
            return AktorHow::NeverRan;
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
        }
        | AktorFailureSource::Task {
            at: crate::AktorAt::Start,
            ..
        } => AktorHow::NeverRan,
        _ => AktorHow::Crashed,
    }
}
