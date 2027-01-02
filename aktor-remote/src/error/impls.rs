use super::*;

pub fn can_retry(cause: AktorRemoteCause, failure_id: Option<FailureId>) -> bool {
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

// The client and server must agree on reuse or one will wait on a connection the other closed.
pub fn can_reuse_connection(cause: AktorRemoteCause) -> bool {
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
