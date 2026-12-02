use super::*;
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
            reason: match error.error.cause {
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
            reason: match error.error.cause {
                WorkerCause::InvalidSetup(reason) => crate::AktorStartReason::InvalidSetup(reason),
                WorkerCause::Closed => crate::AktorStartReason::Stopping,
                _ => crate::AktorStartReason::WorkerHandshake,
            },
            error,
            evidence: crate::InitState::NeverEntered,
        }
    }

    pub fn startup<E: AktorData + 'static>(self) -> crate::setup::StartFailure<E> {
        let mut start = crate::setup::LaunchError::new(self.reason);
        start.failure_id = self.error.failure_id;

        if self.evidence != crate::InitState::NeverEntered
            && let Some(bytes) = self.error.error.data
        {
            match crate::data::decode_value(&bytes) {
                Ok(data) => start.init = Some(data),
                Err(codec) => {
                    let error = WorkerError::<()>::new(WorkerCause::Codec)
                        .er_save("received worker failure", self.error.report)
                        .er_add(crate::report::codec_error(codec));
                    return er_new!(start, error);
                }
            }
        }

        start.er_save("report", self.error.report)
    }
}
