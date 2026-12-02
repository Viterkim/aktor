use super::*;

impl WireFailure {
    pub fn rejected(outcome: AktorDeliveryOutcome, cause: Cause, reason: Rejection) -> Self {
        Self {
            failure_id: None,
            outcome,
            cause,
            reason,
            owner_report: None,
        }
    }

    pub fn closed(
        ((error, report), failure_id): aktor::message::ForwardError,
        reason: Rejection,
    ) -> Self {
        Self {
            failure_id,
            outcome: error.outcome,
            cause: Cause::Closed,
            reason,
            owner_report: Some(report),
        }
    }

    pub fn receipt(&self) -> Option<aktor::FailureId> {
        self.failure_id.filter(|_| self.owner_report.is_some())
    }

    pub fn received(self) -> ErTree<Rejection> {
        self.reason.er_save("remote", self.owner_report)
    }
}
