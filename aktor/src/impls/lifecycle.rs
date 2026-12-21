#[cfg(any(aktor_shared_group, feature = "local"))]
use crate::AktorExecution;
#[cfg(feature = "local")]
use crate::AktorPhase;
#[cfg(any(aktor_shared_group, feature = "local"))]
use crate::{
    AktorFailure, AktorFailureInput, AktorFailureSource,
    report::{Stored, failure_reports, in_aktor},
};
use crate::{AktorShutdownAsync, AktorShutdownOutput, AktorShutdownReport, AktorShutdownSync};
use alloc::string::String;
use core::{
    convert::Infallible,
    fmt,
    future::{Future, Ready, ready},
};
#[cfg(any(aktor_shared_group, feature = "local"))]
use er::*;
#[cfg(any(aktor_shared_group, feature = "local"))]
use {
    crate::{ActorId, AktorOutcome, FailureId, OwnerExit},
    alloc::vec::Vec,
};

impl AktorShutdownOutput<AktorShutdownSync> for () {
    type Future = Ready<()>;

    fn into_shutdown(self) -> Self::Future {
        ready(())
    }
}
impl AktorShutdownOutput<AktorShutdownSync> for Infallible {
    type Future = Ready<()>;

    fn into_shutdown(self) -> Self::Future {
        match self {}
    }
}
impl<F: Future<Output = ()>> AktorShutdownOutput<AktorShutdownAsync> for F {
    type Future = F;

    fn into_shutdown(self) -> Self::Future {
        self
    }
}

impl crate::AktorFailure {
    pub fn report(&self) -> String {
        self.delivery.report()
    }
}

#[cfg(any(aktor_shared_group, feature = "local"))]
impl AktorFailureInput {
    pub(crate) fn from_tree(cause: ErTree<AktorFailureSource<()>>) -> Self {
        Self(cause)
    }

    fn with_caller(self, started: Option<ErSrcLocation>) -> Self {
        let caller = match &self.0.top {
            #[cfg(feature = "std")]
            AktorFailureSource::Actor {
                phase:
                    crate::AktorPhase::Call {
                        caller: Some(caller),
                        ..
                    },
                ..
            } if !in_aktor(caller.file()) => Some(*caller),
            AktorFailureSource::Actor { .. } | AktorFailureSource::ShutdownCallback
                if self.0.src_location.is_none_or(|line| in_aktor(line.file())) =>
            {
                started
            }
            _ => None,
        };

        match caller {
            Some(caller) => Self(self.0.er_at(caller)),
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
        Self::from_tree(AktorFailureSource::actor((), name, kind, phase).er_save("startup", cause))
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

    fn incomplete_cleanup(&self) -> Option<&'static str> {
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

#[cfg(any(aktor_shared_group, feature = "local"))]
#[cfg(not(aktor_host_producer))]
impl Default for crate::Recorder {
    #[track_caller]
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(any(aktor_shared_group, feature = "local"))]
impl crate::Recorder {
    #[track_caller]
    pub fn new(#[cfg(aktor_host_producer)] producer: core::num::NonZeroU128) -> Self {
        let root = ActorId::next();

        Self {
            root,
            #[cfg(aktor_host_producer)]
            producer,
            #[cfg(aktor_shared_group)]
            publication_lost: false,
            stop_cause: None,
            failures: Vec::new(),
            actors: Vec::new(),
            started_at: alloc::vec![(root, core::panic::Location::caller())],
        }
    }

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

    pub(crate) fn snapshot(&self) -> AktorShutdownReport {
        AktorShutdownReport {
            actors: self.actors.clone(),
            failures: self.failures.clone(),
            ended: self.ended(),
        }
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

    pub(crate) fn failure(&self, id: FailureId) -> Option<&AktorFailure> {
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
    ) -> AktorFailure {
        let id = FailureId::next(
            #[cfg(aktor_host_producer)]
            self.producer,
        );
        let started_by = match failure.0.top {
            AktorFailureSource::ShutdownCallback => self.root,
            AktorFailureSource::Actor { .. }
            | AktorFailureSource::AppFailed { .. }
            | AktorFailureSource::GroupDriver => actor,
            #[cfg(any(aktor_dedicated, feature = "bevy"))]
            AktorFailureSource::ApplicationTask => actor,
        };
        let started = self.started_at.iter().find(|(id, _)| *id == started_by);
        let failure = failure.with_caller(started.map(|(_, line)| *line));
        let source = failure.0.top.clone();
        let recorded: Stored<_> = failure.0.into();
        let source = match source {
            AktorFailureSource::Actor {
                name, kind, phase, ..
            } => AktorFailureSource::Actor {
                id: actor,
                name,
                kind,
                phase,
            },
            AktorFailureSource::AppFailed { error_type } => {
                AktorFailureSource::AppFailed { error_type }
            }
            AktorFailureSource::GroupDriver => AktorFailureSource::GroupDriver,
            #[cfg(any(aktor_dedicated, feature = "bevy"))]
            AktorFailureSource::ApplicationTask => AktorFailureSource::ApplicationTask,
            AktorFailureSource::ShutdownCallback => AktorFailureSource::ShutdownCallback,
        };
        AktorFailure {
            id,
            delivery: crate::Delivery::new(id, recorded),
            source,
        }
    }

    #[cfg(aktor_shared_group)]
    pub(crate) fn record(&mut self, failure: AktorFailureInput) -> crate::FailureId {
        self.record_for(self.root, failure).0
    }
}

impl AktorShutdownReport {
    /// You get `Ok(())` for a clean shutdown even past grace, or the error and report when [`failed()`](Self::failed) is true.
    pub fn into_result(self) -> Result<(), (crate::AktorShutdownError, String)> {
        if !self.failed() {
            return Ok(());
        }

        let text = alloc::format!("{self}");

        Err((crate::AktorShutdownError, text))
    }

    /// True when work failed or an owner could not finish cleanup.
    pub fn failed(&self) -> bool {
        #[cfg(any(aktor_shared_group, feature = "local"))]
        if self
            .actors
            .iter()
            .any(|actor| actor.incomplete_cleanup().is_some())
        {
            return true;
        }
        !self.failures.is_empty()
    }
}

impl AktorShutdownReport {
    pub(crate) fn problems(&self) -> impl Iterator<Item = String> {
        #[cfg(not(any(aktor_shared_group, feature = "local")))]
        let failures = self.failures.iter().map(crate::AktorFailure::report);

        #[cfg(any(aktor_shared_group, feature = "local"))]
        let failures =
            failure_reports(&self.failures).chain(self.actors.iter().flat_map(|actor| {
                let late = actor
                    .ran_past_grace()
                    .then(|| alloc::format!("{} exceeded its shutdown grace", actor.name));
                let missed = (actor.retirement() == Some(OwnerExit::LeftRunningBeforeEnd))
                    .then(|| alloc::format!("Shutdown did not start cleanup for {}", actor.name));
                let cleanup = actor.incomplete_cleanup().map(|problem| {
                    let unseen =
                        if actor.retirement() == Some(OwnerExit::LeftRunning) || missed.is_some() {
                            ". Its outcome is unobserved"
                        } else {
                            ""
                        };
                    alloc::format!("{problem} for {}{unseen}", actor.name)
                });

                [late, missed, cleanup].into_iter().flatten()
            }));

        failures
    }
}

impl fmt::Debug for AktorShutdownReport {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, formatter)
    }
}

impl fmt::Display for AktorShutdownReport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(if self.failed() {
            "Shutdown failed"
        } else {
            "Shutdown complete"
        })?;
        #[cfg(any(aktor_shared_group, feature = "local"))]
        if let Some(name) = &self.ended {
            write!(f, " after {name} ended")?;
        }
        for problem in self.problems() {
            write!(f, "\n{problem}")?;
        }
        Ok(())
    }
}
