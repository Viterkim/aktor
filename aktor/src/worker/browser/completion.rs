use super::*;
use crate::{
    AktorPhase, AktorWorkerPhase,
    setup::{LaunchError, StartFailure},
};
use std::any::Any;

pub async fn observe<E: Clone + From<WireFailure>>(
    mut result: watch::Receiver<Option<Result<(), E>>>,
) -> Result<(), E> {
    loop {
        if let Some(result) = result.borrow().clone() {
            return result;
        }

        if result.changed().await.is_err() {
            return Err(WireFailure::new(WorkerCause::Closed).into());
        }
    }
}

impl From<WireFailure> for ReadyFailure {
    fn from(error: WireFailure) -> Self {
        Self {
            reason: match error.cause {
                WorkerCause::Closed => crate::AktorStartReason::Stopping,
                WorkerCause::Setup => crate::AktorStartReason::Init,
                _ => crate::AktorStartReason::WorkerHandshake,
            },
            error,
            evidence: crate::InitState::Unknown,
        }
    }
}

impl ReadyFailure {
    pub(crate) fn entered(error: WireFailure) -> Self {
        Self {
            evidence: crate::InitState::Entered,
            ..Self::from(error)
        }
    }

    pub(crate) fn not_run(error: WireFailure) -> Self {
        Self {
            reason: match error.cause {
                WorkerCause::InvalidSetup(reason) => crate::AktorStartReason::InvalidSetup(reason),
                WorkerCause::Closed => crate::AktorStartReason::Stopping,
                _ => crate::AktorStartReason::WorkerHandshake,
            },
            error,
            evidence: crate::InitState::NeverEntered,
        }
    }

    pub(super) fn startup<E: Pak + 'static>(self, inner: &Inner) -> StartFailure<Box<dyn Any>> {
        let mut start: LaunchError<Box<dyn Any>> = LaunchError {
            reason: self.reason,
            failure_id: self.error.failure_id,
            init: None,
        };

        if self.evidence != crate::InitState::NeverEntered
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
