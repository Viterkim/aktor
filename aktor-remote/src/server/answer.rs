use super::*;

#[derive(Er)]
pub struct EncodeAnswerErr;
pub fn encode(
    answer: Message<'static>,
    limit: usize,
    errors: &ClientFailures,
) -> ErResult<(wire::Frame<'static>, Option<WireFailure>), EncodeAnswerErr> {
    let (mut answer, payload) = wire::Frame::split(answer);
    let error = match wire::Frame::from_parts(&answer, payload, limit) {
        Ok(bytes) => return Ok((bytes, failure_sent(answer))),
        Err(error) => error,
    };
    let cause = match error.top {
        wire::EncodeFrameErr::TooLarge { size, limit } => AktorRemoteCause::ReplyTooLarge {
            size: size as u64,
            limit: limit as u32,
        },
        wire::EncodeFrameErr::Encode => AktorRemoteCause::Codec,
    };

    let failure = match &mut answer {
        wire::Envelope::Answer { output, .. } | wire::Envelope::LatestAnswer { output, .. } => {
            match output {
                Err(failure) => Some(failure),
                Ok(_) => {
                    *output = Err(WireFailure {
                        failure_id: None,
                        outcome: AktorDeliveryOutcome::MayHaveRun,
                        cause,
                        refusal: None,
                        owner_report: None,
                    });
                    None
                }
            }
        }
        wire::Envelope::Reject(failure) => Some(failure),
        _ => er_bail!(EncodeAnswerErr, error),
    };

    let error = if let Some(failure) = failure {
        let owner_report = failure
            .owner_report
            .is_some()
            .then(|| "its report is over max_frame, read it on the server".into());
        let replacement = WireFailure {
            owner_report,
            ..*failure
        };
        let original = std::mem::replace(failure, replacement);
        error.er_add(original.received())
    } else {
        error
    };
    errors.session(cause, error);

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
