use super::{impls::Abandon, needs::ForeignHandle, *};
use crate::{
    AktorExecution, AktorFailureInput, AktorFailureSource, AktorPhase, AktorStartReason,
    CloseRecord, FailureId, InitState,
    setup::{GroupCreation, LaunchError},
    start_context::StartPoll,
};
use alloc::{boxed::Box, format};
use core::{any::Any, panic::Location};
use er::*;

#[cfg(feature = "std")]
pub type Panicked = Box<dyn Any + Send>;
#[cfg(not(feature = "std"))]
pub type Panicked = Infallible;

pub enum Said {
    Error(&'static str, String),
    #[cfg(feature = "std")]
    Panicked(Panicked),
    TooLate,
    Nothing,
}

pub struct NotUp {
    pub said: Said,
    pub ran: bool,
    pub runner: Option<&'static Location<'static>>,
}

// As a plain `Result` nobody could spawn their app, rustc can't prove `'static` for the `dyn` in there.
pub enum GaveUp {
    Heard(AktorStartError<()>, String),
    #[cfg(feature = "std")]
    Panicked(Panicked),
}

#[cfg(feature = "std")]
#[derive(Er)]
struct StartPanicked;

pub async fn give_up<G: AktorSetupGroup>(group: G, mut guard: Abandon<G>, not_up: NotUp) -> GaveUp {
    let NotUp { said, ran, runner } = not_up;
    let kill = group.killswitch(GroupCreation);

    // The caller can drop this while the rest closes, and then only the report still knows the error.
    let failure = match &said {
        Said::Error(error_type, text) => {
            let source = AktorFailureSource::AppFailed { error_type };
            Some(source.er_save("what your `start` returned", text))
        }
        #[cfg(feature = "std")]
        Said::Panicked(payload) => {
            let panic = er_new!(StartPanicked, crate::panic::panics_in(payload));
            Some(AktorFailureSource::GroupDriver.er_add(panic))
        }
        Said::TooLate | Said::Nothing => None,
    };
    let own = failure.map(|mut failure| {
        if let Some(caller) = runner {
            failure = failure.er_at(caller);
        }
        G::fail(&kill, AktorFailureInput::from_tree(failure))
    });

    G::marks_start(&kill, StartPoll::Gone);
    G::stop(&kill);
    group.wait_rollback().await;
    let mut report = group.accept_failure().await;
    report.failures.retain(|failure| Some(failure.id) != own);
    guard.0 = None;

    let (error, text) = match said {
        #[cfg(feature = "std")]
        Said::Panicked(payload) if let Some(caller) = runner => {
            let panic = er_new!(StartPanicked, crate::panic::panic_report(payload)).er_at(caller);
            let mut text = report.problems();
            text.insert(0, crate::report::text(panic.er_snapshot()));

            (AktorStartError::Crashed, text.join("\n"))
        }
        #[cfg(feature = "std")]
        Said::Panicked(payload) => {
            for failure in &report.failures {
                crate::report::report_after_callback(failure);
            }
            return GaveUp::Panicked(payload);
        }
        Said::TooLate | Said::Nothing => {
            let refused = G::failed_start(&kill).is_some_and(|id| never_started(&report, id));
            let error = if G::was_stopped(&kill) {
                AktorStartError::Stopped
            } else if !ran || refused {
                AktorStartError::NeverRan
            } else {
                AktorStartError::Crashed
            };
            (error, crate::report::startup(report))
        }
        Said::Error(_, text) if G::failed_start(&kill).is_none() && died(&report) => {
            let text = format!("{}\n{text}", crate::report::startup(report));
            (AktorStartError::Crashed, text)
        }
        Said::Error(_, text) => (
            AktorStartError::Failed(()),
            crate::report::application_error(report, text),
        ),
    };
    GaveUp::Heard(error, text)
}

fn never_started(report: &CloseRecord, failed: FailureId) -> bool {
    let failure = report.failures.iter().find(|failure| failure.id == failed);
    let Some(AktorFailureSource::Actor { id, .. }) = failure.map(|failure| &failure.source) else {
        return false;
    };

    let mut actors = report.actors.iter();
    actors.any(|actor| actor.id == *id && actor.init == InitState::NeverEntered)
}

fn died(report: &CloseRecord) -> bool {
    report.failures.iter().any(|failure| {
        let AktorFailureSource::Actor { phase, .. } = &failure.source else {
            return false;
        };

        failure.broke() && crashed(phase)
    })
}

fn crashed(phase: &AktorPhase) -> bool {
    match phase {
        AktorPhase::Call { .. } | AktorPhase::Interval | AktorPhase::Runner => true,
        #[cfg(feature = "std")]
        AktorPhase::Turn => true,
        AktorPhase::Background | AktorPhase::Start | AktorPhase::End | AktorPhase::Drop => false,
        #[cfg(any(aktor_dedicated, feature = "bevy", aktor_browser_local))]
        AktorPhase::Join => false,
        #[cfg(aktor_browser_workers)]
        AktorPhase::Worker(crate::AktorWorkerPhase::Transport) => true,
        #[cfg(aktor_browser_workers)]
        AktorPhase::Worker(crate::AktorWorkerPhase::Setup | crate::AktorWorkerPhase::Cleanup) => {
            false
        }
    }
}

pub fn name_failure<G: AktorSetupGroup>(
    kill: &G::AktorKillSwitch,
    source: AktorFailureSource<()>,
    why: ErSnapshot,
) -> FailureId {
    G::startup_id(kill).unwrap_or_else(|| {
        let evidence = source.er_save("why it didn't start", why);
        G::fail_startup(kill, AktorFailureInput::from_tree(evidence))
    })
}

pub fn own_error<G: AktorSetupGroup>(
    kill: &G::AktorKillSwitch,
    failure: &mut StartFailure<Box<dyn Any>>,
) -> Option<(Box<dyn Any>, String)> {
    let error = failure.top.init.take()?;
    let known = failure.top.failure_id;
    let text = known
        .and_then(|id| G::failure_text(kill, id))
        .unwrap_or_else(|| crate::report::text(failure.er_snapshot()));

    Some((error, text))
}

pub fn dropped<G: AktorSetupGroup>(kill: &G::AktorKillSwitch, source: AktorFailureSource<()>) {
    if G::is_stopping(kill) {
        return;
    }

    let failure = er_new!(source, "its start was dropped before it was done");
    G::fail_startup(kill, AktorFailureInput::from_tree(failure));
}

#[track_caller]
pub fn foreign<G: AktorSetupGroup>(
    group: &G,
    name: &str,
    kind: AktorExecution,
    foreign: ForeignHandle,
) -> StartFailure {
    group.record_unstarted(name, kind);
    let source = AktorFailureSource::actor((), name, kind, AktorPhase::Start);
    let kill = group.killswitch(GroupCreation);
    let id = G::fail_startup(&kill, AktorFailureInput::from_tree(foreign.er(|| source)));

    er_new!(LaunchError {
        reason: AktorStartReason::SpawnFailed,
        failure_id: Some(id),
        init: None,
    })
}

#[track_caller]
pub fn invalid<G: AktorSetupGroup>(
    group: &G,
    name: &str,
    kind: AktorExecution,
    cause: ErTree<AktorStartReason>,
) -> StartFailure {
    group.record_unstarted(name, kind);
    let reason = cause.top;
    let source = AktorFailureSource::actor((), name, kind, AktorPhase::Start);
    #[cfg(target_has_atomic = "ptr")]
    let cause = cause.er_share();
    #[cfg(target_has_atomic = "ptr")]
    let evidence = source.er_add(cause.clone());
    #[cfg(not(target_has_atomic = "ptr"))]
    let evidence = source.er_save("why it didn't start", cause.er_snapshot());

    let id = G::fail_startup(
        &group.killswitch(GroupCreation),
        AktorFailureInput::from_tree(evidence),
    );
    let failure = LaunchError {
        reason,
        failure_id: Some(id),
        init: None,
    };
    er_new!(failure, cause)
}

shows! {
    [] Said;
    [] GaveUp;
    [] NotUp (not_up => ran: not_up.ran);
}
