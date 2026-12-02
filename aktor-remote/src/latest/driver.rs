use super::*;

pub async fn drive<I: Send + 'static, O: Send + 'static>(
    inner: Arc<Inner>,
    shared: Arc<Shared<I, O>>,
    operation: Operation,
    encode: fn(&I) -> CodecResult<Vec<u8>>,
    decode: fn(&[u8]) -> CodecResult<O>,
) {
    run(&inner, &shared, operation, encode, decode).await;

    shared.finish();
}

#[derive(Er)]
pub struct LatestErr {
    pub outcome: AktorDeliveryOutcome,
    pub cause: Cause,
    pub msg: &'static str,
    #[er(default)]
    pub rejection: Option<crate::Rejection>,
    #[er(default)]
    pub failure_id: Option<aktor::FailureId>,
}

/// The connection doesn't know how far the update got, `run` adds the outcome.
#[derive(Er)]
pub struct SessionErr {
    pub cause: Cause,
    pub msg: &'static str,
    #[er(default)]
    pub rejected: Option<Rejected>,
}

#[derive(Clone, Copy, Debug)]
pub struct Rejected {
    outcome: AktorDeliveryOutcome,
    id: Option<aktor::FailureId>,
    owner_report: bool,
    reason: crate::Rejection,
}

async fn run<I: Send, O: Send>(
    inner: &Inner,
    shared: &Shared<I, O>,
    operation: Operation,
    encode: fn(&I) -> CodecResult<Vec<u8>>,
    decode: fn(&[u8]) -> CodecResult<O>,
) {
    let mut generation = 0_u64;
    let mut session = None;

    loop {
        if shared.closing() {
            break;
        }

        if shared.pending().is_none() {
            shared.changed.notified().await;
            continue;
        }

        let opened = match inner.take_idle() {
            Ok(Some(active)) => Ok(active),
            Ok(None) => budget(shared, inner.open())
                .await
                .er_with(|error| (error.cause(), operation.name))
                .and_then(|opened| {
                    opened.er_with(|error| {
                        (
                            error.cause,
                            "open latest connection",
                            error.rejection.map(|reason| Rejected {
                                outcome: AktorDeliveryOutcome::NotAdmitted,
                                id: None,
                                owner_report: false,
                                reason,
                            }),
                        )
                    })
                }),
            Err(error) => Err(er_new!(
                (Cause::Protocol, "unexpected data on an idle connection"),
                error
            )),
        };

        let result = match opened {
            Ok(mut active) => {
                let Some(next) = generation.checked_add(1) else {
                    shared.fail(er_new!((
                        AktorDeliveryOutcome::NotAdmitted,
                        Cause::Closed,
                        "latest connection generations exhausted"
                    )));
                    return;
                };

                generation = next;

                let opening = negotiate(&mut active, inner, operation, &mut session, generation);
                let opened = budget(shared, opening)
                    .await
                    .er_with(|error| (error.cause(), operation.name))
                    .and_then(|result| {
                        result.er_with(|error| {
                            (error.cause, "negotiate latest session", error.rejected)
                        })
                    });

                match opened {
                    Ok(session) => connected(active, shared, inner, encode, decode, session).await,
                    Err(error) => Err(error),
                }
            }
            Err(error) => Err(error),
        };

        if shared.closing() {
            break;
        }

        let Err(error) = result else {
            continue;
        };
        if let Some(rejected) = error.top.rejected {
            let cause = error.top.cause;
            shared.fail(er_new!(
                LatestErr::new(
                    rejected.outcome,
                    cause,
                    "server closed the latest session",
                    rejected.reason,
                    rejected.id
                ),
                error
            ));
            return;
        }

        let Some(current) = shared.pending() else {
            let cause = error.top.cause;
            shared.fail(er_new!(
                (
                    AktorDeliveryOutcome::OutcomeUnknown,
                    cause,
                    "lost the latest connection"
                ),
                error
            ));
            return;
        };

        if current.attempts == 0 {
            continue;
        }

        let recoverable = match error.top.cause {
            Cause::Connection | Cause::Timeout | Cause::Closed => true,
            Cause::Codec | Cause::Protocol => false,
        };

        if !recoverable || current.attempts >= current.options.attempts.get() {
            let cause = error.top.cause;
            let error = er_new!((current.outcome, cause, "latest session"), error);

            shared.publish(current.revision, Err(error));
            continue;
        }

        if backoff(shared, current.revision, inner.options.retry_delay).await {
            shared.retry(current.revision, error);
        }
    }
}

#[derive(Er)]
struct NegotiateErr {
    cause: Cause,
    step: &'static str,
    #[er(default)]
    rejected: Option<Rejected>,
}
async fn negotiate(
    active: &mut Active,
    inner: &Inner,
    operation: Operation,
    session: &mut Option<[u8; 16]>,
    generation: u64,
) -> ErResult<[u8; 16], NegotiateErr> {
    loop {
        let start = Message::Latest {
            operation: operation.name.into(),
            session: *session,
            generation,
        };

        wire::write(
            &mut active.stream,
            start,
            active.max_frame.min(inner.options.max_frame),
        )
        .await
        .er_with(|err| (err.cause, "start latest session"))?;

        let answer = inner
            .frames
            .read(&mut active.stream, inner.options.max_frame)
            .await
            .er_with(|err| (err.cause, "read latest acknowledgement"))?;

        match answer {
            Message::LatestReady { session: ready } => {
                *session = Some(ready);
                return Ok(ready);
            }
            Message::LatestExpired if session.is_some() => *session = None,
            Message::Reject(rejected) => {
                let cause = rejected.cause;

                er_bail!(
                    NegotiateErr::new(
                        cause,
                        "the server refused the session",
                        Rejected {
                            outcome: rejected.outcome,
                            id: rejected.failure_id,
                            owner_report: rejected.owner_report.is_some(),
                            reason: rejected.reason
                        }
                    ),
                    rejected.received()
                );
            }
            _ => {
                er_bail!((Cause::Protocol, "expected latest session acknowledgement"));
            }
        }
    }
}

async fn backoff<I, O>(shared: &Shared<I, O>, revision: u64, delay: std::time::Duration) -> bool {
    let waiting = tokio::time::sleep(delay);

    tokio::pin!(waiting);

    loop {
        if shared.closing()
            || !shared
                .pending()
                .is_some_and(|update| update.revision == revision)
        {
            return false;
        }

        tokio::select! {
            _ = &mut waiting => return true,
            _ = shared.changed.notified() => {},
        }
    }
}

#[derive(Er)]
enum BudgetErr {
    Closed,
    Expired { revision: u64 },
}

impl BudgetErr {
    fn cause(&self) -> Cause {
        match self {
            Self::Closed => Cause::Closed,
            Self::Expired { .. } => Cause::Timeout,
        }
    }
}

async fn budget<I, O, T>(
    shared: &Shared<I, O>,
    future: impl Future<Output = T>,
) -> ErResult<T, BudgetErr> {
    tokio::pin!(future);

    loop {
        let update = shared.pending().er(BudgetErr::closed)?;

        shared.attempt(update.revision);

        tokio::select! {
            output = &mut future => return Ok(output),
            _ = shared.changed.notified() => {},
            _ = sleep_until(update.deadline) => er_bail!(BudgetErr::expired(update.revision)),
        }
    }
}

fn acknowledge<I, O>(shared: &Shared<I, O>, revision: u64) {
    if shared.seen.send_if_modified(|seen| {
        if revision <= *seen {
            return false;
        }

        *seen = revision;
        true
    }) {
        shared.changed.notify_one();
    }
}

async fn connected<I: Send, O: Send>(
    active: Active,
    shared: &Shared<I, O>,
    inner: &Inner,
    encode: fn(&I) -> CodecResult<Vec<u8>>,
    decode: fn(&[u8]) -> CodecResult<O>,
    session: [u8; 16],
) -> ErResult<(), SessionErr> {
    let limit = inner.options.max_frame;
    let compress = active.compress;
    let (mut reader, mut writer) = tokio::io::split(active.stream);

    shared.seen.send_replace(0);

    let (result, abandoned): (ErResult<(), SessionErr>, bool) = {
        #[derive(Er)]
        struct ReadReplyErr {
            cause: Cause,
            step: &'static str,
            #[er(default)]
            rejected: Option<Rejected>,
        }
        let reading = async {
            loop {
                let reply = inner
                    .frames
                    .read(&mut reader, limit)
                    .await
                    .er_with(|err| (err.cause, "read latest reply"))?;

                match reply {
                    Message::LatestClosed => {
                        if let Some(update) = shared.pending() {
                            shared.publish(
                                update.revision,
                                Err(er_new!((
                                    update.outcome,
                                    Cause::Closed,
                                    "actor closed before answering the update"
                                ))),
                            );
                        } else {
                            shared.finish();
                        }
                        return ErOk::<_, ReadReplyErr>(());
                    }
                    Message::LatestSeen { revision } => acknowledge(shared, revision),
                    Message::LatestAnswer { revision, output } => {
                        acknowledge(shared, revision);

                        if !shared
                            .pending()
                            .is_some_and(|update| update.revision == revision)
                        {
                            continue;
                        }

                        let output = match output {
                            Ok(bytes) => decode(&bytes)
                                .map_err(aktor::data::DataError::into_parts)
                                .er((
                                    AktorDeliveryOutcome::OutcomeUnknown,
                                    Cause::Codec,
                                    "decode latest reply",
                                )),
                            Err(failure) => {
                                let (outcome, cause) = (failure.outcome, failure.cause);

                                Err(er_new!(
                                    LatestErr::new(
                                        outcome,
                                        cause,
                                        "the server answered with a failure",
                                        Some(failure.reason),
                                        failure.failure_id
                                    ),
                                    failure.received()
                                ))
                            }
                        };

                        shared.publish(revision, output);
                    }
                    Message::Reject(rejected) => {
                        let cause = rejected.cause;

                        er_bail!(
                            ReadReplyErr::new(
                                cause,
                                "the server dropped the session",
                                Rejected {
                                    outcome: rejected.outcome,
                                    id: rejected.failure_id,
                                    owner_report: rejected.owner_report.is_some(),
                                    reason: rejected.reason
                                }
                            ),
                            rejected.received()
                        );
                    }
                    _ => er_bail!((Cause::Protocol, "expected latest reply")),
                }
            }
        };

        #[derive(Er)]
        struct WriteUpdateErr {
            cause: Cause,
            step: &'static str,
        }
        let writing = async {
            let mut sent = None;

            loop {
                if shared.closing() {
                    return ErOk::<_, WriteUpdateErr>(());
                }

                let Some(update) = shared.pending() else {
                    shared.changed.notified().await;
                    continue;
                };

                if let Some(sent) = sent
                    && (sent == update.revision || *shared.seen.borrow() < sent)
                {
                    tokio::select! {
                        _ = shared.changed.notified() => continue,
                        _ = sleep_until(update.deadline) => {
                            // A replacement can expire while the previous update still needs an acknowledgement.
                            shared.attempt(update.revision);
                            er_bail!(WriteUpdateErr::new(Cause::Timeout, "remote latest update timed out"));
                        },
                    }
                }

                let Some(update) = shared.encode(update.revision, encode) else {
                    continue;
                };
                let Some(input) = update.input else {
                    continue;
                };

                shared.attempt(update.revision);

                let input = match input {
                    Ok(input) => input,
                    Err(error) => {
                        let error =
                            er_new!((update.outcome, Cause::Codec, "encode latest input"), error);

                        shared.publish(update.revision, Err(error));
                        return ErOk::<_, WriteUpdateErr>(());
                    }
                };

                let message = Message::Update {
                    session,
                    revision: update.revision,
                    input: input.as_slice().into(),
                };
                let bytes = match wire::Frame::encode(message, active.max_frame.min(limit)) {
                    Ok(bytes) => bytes,
                    Err(error) => {
                        let error = er_new!(
                            (update.outcome, Cause::Codec, "encode latest update"),
                            error
                        );

                        shared.publish(update.revision, Err(error));
                        return ErOk::<_, WriteUpdateErr>(());
                    }
                };
                let bytes = bytes.compress(compress);

                let written = timeout_at(update.deadline, bytes.write(&mut writer))
                    .await
                    .er((Cause::Timeout, "remote latest write timed out"))?;

                written.er((Cause::Connection, "send latest update"))?;

                let mut slot = shared.lock();

                if let Some(pending) = &mut slot.pending
                    && pending.update.revision == update.revision
                {
                    pending.update.outcome = AktorDeliveryOutcome::OutcomeUnknown;
                }

                sent = Some(update.revision);
            }
        };

        tokio::select! {
            result = reading => (result.er_with(|error: &ReadReplyErr| (error.cause, "receive latest reply", error.rejected)), false),
            result = writing => (result.er_with(|error: &WriteUpdateErr| (error.cause, "write latest update")), true),
            _ = shared.cancel.notified() => (Ok(()), true),
        }
    };
    if abandoned {
        crate::connection::finish(reader.unsplit(writer), inner.options.timeout);
    } else if let Err(error) = &result
        && let Some(Rejected {
            id: Some(id),
            owner_report: true,
            ..
        }) = error.top.rejected
        && let Some(receipt) = shared.receipt.upgrade()
    {
        let stream = reader.unsplit(writer);
        *receipt.lock().unwrap() = Some(crate::receipt::confirm(
            stream,
            id,
            limit,
            inner.options.timeout,
        ));
    }
    result
}
