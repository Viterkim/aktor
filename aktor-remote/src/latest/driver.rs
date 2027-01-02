use super::*;
use crate::connection::spawn_drain;

#[derive(Er)]
pub struct LatestErr {
    pub outcome: AktorDeliveryOutcome,
    pub cause: AktorRemoteCause,
    pub msg: &'static str,
    #[er(default, fmt_skip)]
    pub refusal: Option<AktorRefusal>,
    #[er(default, fmt_skip)]
    pub failure_id: Option<aktor::FailureId>,
}

#[derive(Er)]
pub struct SessionErr {
    #[er(fmt_skip)]
    pub cause: AktorRemoteCause,
    pub msg: &'static str,
    #[er(default, fmt_skip)]
    pub rejected: Option<Rejected>,
}

#[derive(Clone, Copy, Debug)]
pub struct Rejected {
    pub outcome: AktorDeliveryOutcome,
    pub failure_id: Option<aktor::FailureId>,
    pub refusal: Option<AktorRefusal>,
}
impl From<&WireFailure> for Rejected {
    fn from(failure: &WireFailure) -> Self {
        Self {
            outcome: failure.outcome,
            failure_id: failure.failure_id,
            refusal: failure.refusal,
        }
    }
}

pub async fn drive<I: Send, O: Send>(
    inner: Arc<Inner>,
    shared: Arc<Shared<I, O>>,
    operation: AktorOperation,
    codec: LatestCodec<I, O>,
) {
    let mut session = Session {
        id: None,
        generation: 0,
        reset_attempts: false,
    };

    let mut attempts = 0;
    let mut failures = FailedAttempts::default();

    // Wait for input only on startup so the client can reconnect even when no update is pending.
    while !shared.closing() && shared.pending_revision().is_none() {
        shared.changed.notified().await;
    }

    while !shared.closing() {
        let result = run_session(&mut session, &inner, &shared, operation, &codec).await;
        if shared.closing() {
            break;
        }
        let Err(error) = result else {
            continue;
        };

        if core::mem::take(&mut session.reset_attempts) {
            attempts = 0;
            failures = FailedAttempts::default();
        }
        attempts += 1;

        let failure_id = error.top.rejected.and_then(|rejected| rejected.failure_id);
        if !can_retry(error.top.cause, failure_id) || attempts >= shared.max_attempts() {
            let error = shared.session_error(error);
            shared.fail(
                error
                    .er_add(failures.first)
                    .er_add(failures.more.into_iter()),
            );
            break;
        }
        failures.push(error);

        if !wait_for_retry(&shared, inner.options.retry_delay).await {
            break;
        }
        shared.mark_retry();
    }

    shared.finish();
}

struct Session {
    id: Option<[u8; 16]>,
    generation: u64,
    // Reset the retry count on completion. Resetting on `seen` would let a busy sender
    // retry forever without the actor finishing a single call.
    reset_attempts: bool,
}

async fn run_session<I: Send, O: Send>(
    session: &mut Session,
    inner: &Inner,
    shared: &Shared<I, O>,
    operation: AktorOperation,
    codec: &LatestCodec<I, O>,
) -> ErResult<(), SessionErr> {
    let attempt_deadline = shared.deadline()?;

    let idle = inner.take_idle().er((
        AktorRemoteCause::Protocol,
        "unexpected data on an idle connection",
    ))?;
    let mut active = match idle {
        Some(active) => active,
        None => with_deadline(attempt_deadline, shared, inner.open())
            .await
            .er_with(|error| (error.cause(), "open latest connection"))?
            .er_with(|error| {
                (
                    error.cause,
                    "open latest connection",
                    error.refusal.map(|refusal| Rejected {
                        outcome: AktorDeliveryOutcome::NeverRan,
                        failure_id: None,
                        refusal: Some(refusal),
                    }),
                )
            })?,
    };

    session.generation = session.generation.checked_add(1).er((
        AktorRemoteCause::Setup,
        "latest connection generations exhausted",
    ))?;
    let opening = negotiate(
        &mut active,
        inner,
        operation,
        &mut session.id,
        session.generation,
    );
    let id = with_deadline(attempt_deadline, shared, opening)
        .await
        .er_with(|error| (error.cause(), "negotiate latest session"))?
        .er_with(|error| (error.cause, "negotiate latest session", error.rejected))?;

    session.reset_attempts = shared.pending_revision().is_none();
    exchange_updates(
        active,
        shared,
        inner,
        codec,
        id,
        attempt_deadline,
        &mut session.reset_attempts,
    )
    .await
}

#[derive(Er)]
struct NegotiateErr {
    #[er(fmt_skip)]
    cause: AktorRemoteCause,
    step: &'static str,
    #[er(default, fmt_skip)]
    rejected: Option<Rejected>,
}
async fn negotiate(
    active: &mut Active,
    inner: &Inner,
    operation: AktorOperation,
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
            Message::Reject(failure) => er_bail!(
                (
                    failure.cause,
                    "the server refused the session",
                    Rejected::from(&failure)
                ),
                failure.received()
            ),
            other => er_bail!(
                (AktorRemoteCause::Protocol, "read latest acknowledgement"),
                other.unexpected("LatestReady, LatestExpired or Reject")
            ),
        }
    }
}

async fn wait_for_retry<I, O>(shared: &Shared<I, O>, delay: Duration) -> bool {
    let timer = tokio::time::sleep(delay);
    tokio::pin!(timer);

    while !shared.closing() {
        tokio::select! {
            _ = &mut timer => return true,
            _ = shared.changed.notified() => {},
        }
    }
    false
}

#[derive(Er)]
enum WaitErr {
    Closed,
    Expired { timeout: Duration },
}
impl WaitErr {
    fn cause(&self) -> AktorRemoteCause {
        match self {
            Self::Closed => AktorRemoteCause::Closed,
            Self::Expired { .. } => AktorRemoteCause::Timeout,
        }
    }
}
async fn with_deadline<I, O, T>(
    deadline: Instant,
    shared: &Shared<I, O>,
    future: impl Future<Output = T>,
) -> ErResult<T, WaitErr> {
    tokio::pin!(future);

    while !shared.closing() {
        tokio::select! {
            output = &mut future => return Ok(output),
            _ = shared.changed.notified() => {},
            _ = sleep_until(deadline) => er_bail!(WaitErr::expired(shared.timeout)),
        }
    }
    er_bail!(WaitErr::Closed)
}

fn record_progress<I, O>(shared: &Shared<I, O>, update: Progress) {
    if shared.progress.send_if_modified(|progress| {
        let previous = *progress;
        progress.seen = progress.seen.max(update.seen);
        progress.done = progress.done.max(update.done);
        *progress != previous
    }) {
        shared.changed.notify_one();
    }
}

struct Sent {
    revision: u64,
    done: u64,
    deadline: Instant,
}

async fn exchange_updates<I: Send, O: Send>(
    active: Active,
    shared: &Shared<I, O>,
    inner: &Inner,
    codec: &LatestCodec<I, O>,
    session: [u8; 16],
    attempt_deadline: Instant,
    reset_attempts: &mut bool,
) -> ErResult<(), SessionErr> {
    let limit = inner.options.max_frame;
    let (mut reader, mut writer) = tokio::io::split(active.stream);

    shared.progress.send_replace(Progress::default());

    let result: ErResult<(), SessionErr> = {
        let reading = async {
            loop {
                let reply = inner
                    .frames
                    .read(&mut reader, limit)
                    .await
                    .er_with(|err| (err.cause, "read latest reply"))?;

                match reply {
                    Message::LatestClosed if shared.pending_revision().is_some() => er_bail!((
                        AktorRemoteCause::Closed,
                        "actor closed before answering the update"
                    )),
                    Message::LatestClosed if shared.max_attempts() > 1 => {
                        er_bail!((AktorRemoteCause::Closed, "the server closed the session"))
                    }
                    Message::LatestClosed => {
                        shared.finish();
                        return ErOk::<_, SessionErr>(());
                    }
                    Message::Alive => {}
                    Message::LatestProgress(progress) => {
                        *reset_attempts |= progress.done > 0;
                        record_progress(shared, progress);
                    }
                    Message::LatestAnswer { revision, output } => {
                        *reset_attempts = true;
                        record_progress(
                            shared,
                            Progress {
                                seen: revision,
                                done: revision,
                            },
                        );

                        let output = match output {
                            Ok(_) if shared.discard_reply(revision) => continue,
                            Ok(bytes) => (codec.decode)(&bytes).er((
                                AktorDeliveryOutcome::MayHaveRun,
                                AktorRemoteCause::Codec,
                                "decode latest reply",
                            )),
                            Err(failure) => er_bail!(
                                (
                                    failure.cause,
                                    "server reported a failed update",
                                    Rejected::from(&failure)
                                ),
                                failure.received()
                            ),
                        };

                        shared.publish(revision, output);
                    }
                    Message::Reject(failure) => er_bail!(
                        (
                            failure.cause,
                            "the server dropped the session",
                            Rejected::from(&failure)
                        ),
                        failure.received()
                    ),
                    other => er_bail!(
                        (AktorRemoteCause::Protocol, "read latest reply"),
                        other.unexpected("LatestAnswer, LatestProgress, LatestClosed or Reject")
                    ),
                }
            }
        };

        let writing = async {
            let mut sent = None::<Sent>;

            loop {
                if shared.closing() {
                    return ErOk::<_, SessionErr>(());
                }

                let Some(revision) = shared.pending_revision() else {
                    shared.changed.notified().await;
                    continue;
                };

                let progress = *shared.progress.borrow();
                if let Some(sent) = &mut sent {
                    if progress.done > sent.done {
                        sent.done = progress.done;
                        sent.deadline = shared.deadline()?;
                    }

                    if sent.revision == revision || progress.seen < sent.revision {
                        tokio::select! {
                            _ = shared.changed.notified() => continue,
                            _ = sleep_until(sent.deadline) => er_bail!(
                                (AktorRemoteCause::Timeout, "remote latest update timed out"),
                                WaitErr::expired(shared.timeout)
                            ),
                        }
                    }
                }

                let Some(Update {
                    encoded: Some(input),
                    outcome,
                    deadline: update_deadline,
                    ..
                }) = shared.encode(revision, codec.encode)
                else {
                    continue;
                };

                let input = match input {
                    Ok(input) => input,
                    Err(error) => {
                        let error = er_new!(
                            (outcome, AktorRemoteCause::Codec, "encode latest input"),
                            error
                        );

                        shared.publish(revision, Err(error));
                        continue;
                    }
                };

                let message = Message::Update {
                    session,
                    revision,
                    input: input.as_slice().into(),
                };
                let bytes = match wire::Frame::encode(message, active.max_frame.min(limit)) {
                    Ok(bytes) => bytes,
                    Err(error) => {
                        let error = er_new!(
                            (outcome, AktorRemoteCause::Codec, "encode latest update"),
                            error
                        );

                        shared.publish(revision, Err(error));
                        continue;
                    }
                };
                let bytes = bytes.compress(inner.options.compress);

                let deadline = match &sent {
                    Some(sent) if sent.done < sent.revision => sent.deadline,
                    _ => update_deadline.max(attempt_deadline),
                };
                timeout_at(deadline, bytes.write(&mut writer))
                    .await
                    .er((AktorRemoteCause::Timeout, "remote latest write timed out"))?
                    .er((AktorRemoteCause::Connection, "send latest update"))?;

                let mut slot = shared.slot.lock();
                if let Some(pending) = &mut slot.pending
                    && pending.update.revision == revision
                {
                    pending.update.outcome = AktorDeliveryOutcome::MayHaveRun;
                }

                sent = Some(Sent {
                    revision,
                    done: progress.done,
                    deadline,
                });
            }
        };

        tokio::select! {
            result = reading => return result,
            result = writing => result,
        }
    };

    spawn_drain(reader.unsplit(writer), inner.options.timeout);
    result
}
