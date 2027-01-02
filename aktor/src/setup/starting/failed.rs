use super::{needs::ForeignHandle, *};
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

pub enum StartExit {
    Error(&'static str, String),
    #[cfg(feature = "std")]
    Panicked(Panicked),
    Interrupted {
        ran: bool,
    },
}

// With a plain `Result` rustc can't prove the panic payload is `'static`, so spawning the app fails.
pub enum Rollback {
    Failed(AktorStartError<()>, String),
    #[cfg(feature = "std")]
    Panicked(Panicked),
}

#[cfg(feature = "std")]
#[derive(Er)]
struct StartPanicked;

pub async fn rollback<G: AktorSetupGroup>(
    group: G,
    mut guard: StartupGuard<G>,
    exit: StartExit,
    caller: Option<&'static Location<'static>>,
) -> Rollback {
    let kill = group.killswitch(GroupCreation);

    let failure = match &exit {
        StartExit::Error(_, _) if caller.is_some() && G::failed_start(&kill).is_some() => None,
        StartExit::Error(error_type, text) => {
            let source = AktorFailureSource::AppFailed { error_type };
            Some(source.er_save("error from `start`", text))
        }
        #[cfg(feature = "std")]
        StartExit::Panicked(payload) => {
            let panic = er_new!(StartPanicked, crate::panic::panics_in(payload));
            Some(AktorFailureSource::GroupDriver.er_add(panic))
        }
        StartExit::Interrupted { .. } => None,
    };
    let failure_id = failure.map(|mut failure| {
        if let Some(caller) = caller {
            failure = failure.er_at(caller);
        }
        G::fail(&kill, AktorFailureInput::from_tree(failure))
    });

    G::set_start_poll(&kill, StartPoll::Gone);
    G::stop(&kill);
    group.wait_rollback().await;
    let mut report = group.accept_failure().await;
    report
        .failures
        .retain(|failure| Some(failure.id) != failure_id);
    guard.0 = None;

    let (error, text) = match exit {
        #[cfg(feature = "std")]
        StartExit::Panicked(payload) if let Some(caller) = caller => {
            let panic = er_new!(StartPanicked, crate::panic::panic_report(payload)).er_at(caller);
            let mut text = report.problems();
            text.insert(0, crate::report::text(panic.er_snapshot()));

            (AktorStartError::Crashed, text.join("\n"))
        }
        #[cfg(feature = "std")]
        StartExit::Panicked(payload) => {
            for failure in &report.failures {
                crate::report::report_after_callback(failure);
            }
            return Rollback::Panicked(payload);
        }
        StartExit::Interrupted { ran } => {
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
        StartExit::Error(_, text) if G::failed_start(&kill).is_none() && actor_crashed(&report) => {
            let text = format!("{}\n{text}", crate::report::startup(report));
            (AktorStartError::Crashed, text)
        }
        StartExit::Error(_, text) => (
            AktorStartError::Failed(()),
            crate::report::application_error(report, text),
        ),
    };
    Rollback::Failed(error, text)
}

fn never_started(report: &CloseRecord, failed: FailureId) -> bool {
    let failure = report.failures.iter().find(|failure| failure.id == failed);
    let Some(AktorFailureSource::Actor { id, .. }) = failure.map(|failure| &failure.source) else {
        return false;
    };

    report
        .actors
        .iter()
        .any(|actor| actor.id == *id && actor.init == InitState::NeverEntered)
}

fn actor_crashed(report: &CloseRecord) -> bool {
    report.failures.iter().any(|failure| {
        let AktorFailureSource::Actor { phase, .. } = &failure.source else {
            return false;
        };

        if !failure.broke() {
            return false;
        }

        match phase {
            AktorPhase::Call { .. } | AktorPhase::Interval | AktorPhase::Runner => true,
            #[cfg(feature = "std")]
            AktorPhase::Turn => true,
            AktorPhase::Background | AktorPhase::Start | AktorPhase::End | AktorPhase::Drop => {
                false
            }
            #[cfg(any(aktor_dedicated, feature = "bevy", aktor_browser_local))]
            AktorPhase::Join => false,
            #[cfg(aktor_browser_workers)]
            AktorPhase::Worker(crate::AktorWorkerPhase::Transport) => true,
            #[cfg(aktor_browser_workers)]
            AktorPhase::Worker(
                crate::AktorWorkerPhase::Setup | crate::AktorWorkerPhase::Cleanup,
            ) => false,
        }
    })
}

pub fn record_start_failure<G: AktorSetupGroup>(
    kill: &G::AktorKillSwitch,
    source: AktorFailureSource<()>,
    snapshot: ErSnapshot,
) -> FailureId {
    G::startup_id(kill).unwrap_or_else(|| {
        let evidence = source.er_save("startup error", snapshot);
        G::fail_startup(kill, AktorFailureInput::from_tree(evidence))
    })
}

pub fn take_start_error<G: AktorSetupGroup>(
    kill: &G::AktorKillSwitch,
    failure: &mut StartFailure<Box<dyn Any>>,
) -> Option<(Box<dyn Any>, String)> {
    let error = failure.top.init.take()?;
    let text = failure
        .top
        .failure_id
        .and_then(|id| G::failure_text(kill, id))
        .unwrap_or_else(|| crate::report::text(failure.er_snapshot()));

    Some((error, text))
}

pub fn dropped<G: AktorSetupGroup>(kill: &G::AktorKillSwitch, source: AktorFailureSource<()>) {
    if G::is_stopping(kill) {
        return;
    }

    let failure = er_new!(
        source,
        "the actor's startup future was dropped before completion"
    );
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
    let evidence = source.er_save("startup error", cause.er_snapshot());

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
    [] StartExit;
    [] Rollback;
}
