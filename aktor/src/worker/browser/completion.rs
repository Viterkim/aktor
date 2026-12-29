use super::*;
use crate::{
    AktorPhase, AktorWorkerPhase,
    setup::{LaunchError, StartFailure},
};
use std::any::Any;

pub async fn wait_ready(
    mut result: watch::Receiver<Option<Result<(), ReadyFailure>>>,
) -> Result<(), Box<ReadyFailure>> {
    loop {
        if let Some(result) = result.borrow().clone() {
            return result.map_err(Box::new);
        }

        if result.changed().await.is_err() {
            return Err(Box::new(WireFailure::new(WorkerCause::Closed).into()));
        }
    }
}

impl From<WireFailure> for ReadyFailure {
    fn from(error: WireFailure) -> Self {
        Self {
            reason: match error.cause {
                WorkerCause::Closed => AktorStartReason::Stopping,
                WorkerCause::Setup => AktorStartReason::Init,
                _ => AktorStartReason::WorkerHandshake,
            },
            error,
            evidence: InitState::Unknown,
        }
    }
}

impl ReadyFailure {
    pub(crate) fn entered(error: WireFailure) -> Self {
        Self {
            evidence: InitState::Entered,
            ..Self::from(error)
        }
    }

    pub(crate) fn not_run(error: WireFailure) -> Self {
        Self {
            reason: match error.cause {
                WorkerCause::InvalidSetup(reason) => AktorStartReason::InvalidSetup(reason),
                WorkerCause::Closed => AktorStartReason::Stopping,
                _ => AktorStartReason::WorkerHandshake,
            },
            error,
            evidence: InitState::NeverEntered,
        }
    }

    pub(super) fn startup<E: Pak + 'static>(self, inner: &Inner) -> StartFailure<Box<dyn Any>> {
        let mut start: LaunchError<Box<dyn Any>> = LaunchError {
            reason: self.reason,
            failure_id: self.error.failure_id,
            init: None,
        };

        if self.evidence != InitState::NeverEntered
            && let Some(bytes) = self.error.data
        {
            match codec(|| decode::<E>(&bytes)) {
                Ok(data) => start.init = Some(Box::new(data)),
                Err(error) => {
                    let phase = AktorPhase::Worker(AktorWorkerPhase::Setup);
                    start.failure_id = Some(inner.record_at(phase, &WireFailure::from_tree(error)));
                }
            }
        }

        start.er_save("what the worker reported", self.error.report)
    }
}
