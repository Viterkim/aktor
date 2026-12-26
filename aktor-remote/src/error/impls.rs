use super::*;

pub fn tries_again(cause: AktorRemoteCause, failure_id: Option<FailureId>) -> bool {
    match cause {
        AktorRemoteCause::Connection | AktorRemoteCause::Timeout | AktorRemoteCause::Closed => {
            failure_id.is_none()
        }
        AktorRemoteCause::Protocol
        | AktorRemoteCause::Codec
        | AktorRemoteCause::ReplyTooLarge { .. }
        | AktorRemoteCause::Crashed
        | AktorRemoteCause::Setup => false,
    }
}

/// Client and server both go by this after an answer that failed. If they don't agree, one of them waits on a
/// connection the other one dropped.
pub fn keeps_connection(cause: AktorRemoteCause) -> bool {
    match cause {
        AktorRemoteCause::Connection
        | AktorRemoteCause::Timeout
        | AktorRemoteCause::Codec
        | AktorRemoteCause::ReplyTooLarge { .. } => true,
        AktorRemoteCause::Closed
        | AktorRemoteCause::Crashed
        | AktorRemoteCause::Setup
        | AktorRemoteCause::Protocol => false,
    }
}

impl WireFailure {
    #[cfg(feature = "server")]
    pub fn refused(cause: AktorRemoteCause, refusal: AktorRefusal) -> Self {
        Self {
            failure_id: None,
            outcome: AktorDeliveryOutcome::NeverRan,
            cause,
            refusal: Some(refusal),
            owner_report: None,
        }
    }

    pub fn received(self) -> ErTree<ReceivedErr> {
        let error = match self.refusal {
            Some(refusal) => ReceivedErr::Refused(refusal),
            None => ReceivedErr::Failed(self.cause),
        };

        error.er_save("the server's report", self.owner_report)
    }
}
