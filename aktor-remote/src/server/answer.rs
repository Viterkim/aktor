use super::*;

#[derive(Er)]
pub struct EncodeAnswerErr;
pub fn encode(
    answer: Message<'static>,
    limit: usize,
    errors: &Failures,
) -> ErResult<(wire::Frame<'static>, Option<WireFailure>), EncodeAnswerErr> {
    let (mut answer, payload) = wire::Frame::split(answer);
    let error = match wire::Frame::from_parts(&answer, payload, limit) {
        Ok(bytes) => return Ok((bytes, failure_sent(answer))),
        Err(error) => error,
    };
    let reason = match error.top {
        wire::EncodeFrameErr::TooLarge { size, limit } => Rejection::ReplyTooLarge {
            size: size as u64,
            limit: limit as u32,
        },
        wire::EncodeFrameErr::Encode => Rejection::ReplyEncoding,
    };

    // Even MIN_FRAME can carry the reason and the owner's failure ID.
    let failure = match &mut answer {
        wire::Envelope::Answer { output, .. } | wire::Envelope::LatestAnswer { output, .. } => {
            match output {
                Err(failure) => Some(failure),
                Ok(_) => {
                    *output = Err(WireFailure::rejected(
                        AktorDeliveryOutcome::OutcomeUnknown,
                        Cause::Codec,
                        reason,
                    ));
                    None
                }
            }
        }
        wire::Envelope::Reject(failure) => Some(failure),
        _ => er_bail!(EncodeAnswerErr, error),
    };

    let error = if let Some(failure) = failure {
        let reason = if failure.failure_id.is_none() && failure.owner_report.is_some() {
            failure.reason
        } else {
            reason
        };
        let replacement = WireFailure {
            reason,
            owner_report: None,
            ..*failure
        };
        let original = std::mem::replace(failure, replacement);
        error.er_add(original.received())
    } else {
        error
    };
    errors.record(er_new!(ServerFailure::session(Cause::Codec), error));

    wire::Frame::from_parts(&answer, Default::default(), limit)
        .map(|bytes| (bytes, failure_sent(answer)))
        .er(())
}

fn failure_sent(answer: wire::Envelope<'_, usize>) -> Option<WireFailure> {
    match answer {
        wire::Envelope::Reject(failure) => Some(failure),
        wire::Envelope::Answer { output, .. } | wire::Envelope::LatestAnswer { output, .. } => {
            output.err()
        }
        _ => None,
    }
}
