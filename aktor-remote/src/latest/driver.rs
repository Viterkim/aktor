use super::*;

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
    pub id: Option<aktor::FailureId>,
    pub refusal: Option<AktorRefusal>,
}
impl From<&WireFailure> for Rejected {
    fn from(failure: &WireFailure) -> Self {
        Self {
            outcome: failure.outcome,
            id: failure.failure_id,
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
    let mut line = Line {
        session: None,
        generation: 0,
        works: false,
    };

    // Resetting this for every new value would keep a busy sender from hearing that the server is gone.
    let mut tries = 0;
    let mut earlier = FailedTries::default();

    // Only the first connection waits for a value. Reconnect even when there's nothing to send.
    while !shared.closing() && shared.pending_revision().is_none() {
        shared.changed.notified().await;
    }

    while !shared.closing() {
        let result = connect(&mut line, &inner, &shared, operation, &codec).await;
        if shared.closing() {
            break;
        }
        let Err(error) = result else {
            continue;
        };

        if core::mem::take(&mut line.works) {
            tries = 0;
            earlier = FailedTries::default();
        }
        tries += 1;

        let failure_id = error.top.rejected.and_then(|rejected| rejected.id);
        if !tries_again(error.top.cause, failure_id) || tries >= shared.max_attempts() {
            let error = shared.lost(error);
            shared.fail(error.er_add(earlier.first).er_add(earlier.more.into_iter()));
            break;
        }
        earlier.push(error);

        if !pause(&shared, inner.options.retry_delay).await {
            break;
        }
        shared.sending_again();
    }

    shared.finish();
}

struct Line {
    session: Option<[u8; 16]>,
    generation: u64,
    /// The actor did something, or we're connected with nothing to send. `seen` alone doesn't count, a stuck actor
    /// still gets that far.
    works: bool,
}

async fn connect<I: Send, O: Send>(
    line: &mut Line,
    inner: &Inner,
    shared: &Shared<I, O>,
    operation: AktorOperation,
    codec: &LatestCodec<I, O>,
) -> ErResult<(), SessionErr> {
    let until = shared.deadline()?;

    let idle = inner.take_idle().er((
        AktorRemoteCause::Protocol,
        "unexpected data on an idle connection",
    ))?;
    let mut active = match idle {
        Some(active) => active,
        None => within(until, shared, inner.open())
            .await
            .er_with(|error| (error.cause(), "open latest connection"))?
            .er_with(|error| {
                (
                    error.cause,
                    "open latest connection",
                    error.refusal.map(|refusal| Rejected {
                        outcome: AktorDeliveryOutcome::NeverRan,
                        id: None,
                        refusal: Some(refusal),
                    }),
                )
            })?,
    };

    line.generation = line.generation.checked_add(1).er((
        AktorRemoteCause::Setup,
        "latest connection generations exhausted",
    ))?;
    let opening = negotiate(
        &mut active,
        inner,
        operation,
        &mut line.session,
        line.generation,
    );
    let session = within(until, shared, opening)
        .await
        .er_with(|error| (error.cause(), "negotiate latest session"))?
        .er_with(|error| (error.cause, "negotiate latest session", error.rejected))?;

    line.works = shared.pending_revision().is_none();
    connected(
        active,
        shared,
        inner,
        codec,
        session,
        until,
        &mut line.works,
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

async fn pause<I, O>(shared: &Shared<I, O>, delay: Duration) -> bool {
    let waiting = tokio::time::sleep(delay);
    tokio::pin!(waiting);

    while !shared.closing() {
        tokio::select! {
            _ = &mut waiting => return true,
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
async fn within<I, O, T>(
    until: Instant,
    shared: &Shared<I, O>,
    future: impl Future<Output = T>,
) -> ErResult<T, WaitErr> {
    tokio::pin!(future);

    while !shared.closing() {
        tokio::select! {
            output = &mut future => return Ok(output),
            _ = shared.changed.notified() => {},
            _ = sleep_until(until) => er_bail!(WaitErr::expired(shared.timeout)),
        }
    }
    er_bail!(WaitErr::Closed)
}

fn advance<I, O>(shared: &Shared<I, O>, to: Progress) {
    if shared.progress.send_if_modified(|progress| {
        let next = Progress {
            seen: progress.seen.max(to.seen),
            done: progress.done.max(to.done),
        };
        core::mem::replace(progress, next) != next
    }) {
        shared.changed.notify_one();
    }
}

struct Sent {
    revision: u64,
    done: u64,
    deadline: Instant,
}

async fn connected<I: Send, O: Send>(
    active: Active,
    shared: &Shared<I, O>,
    inner: &Inner,
    codec: &LatestCodec<I, O>,
    session: [u8; 16],
    until: Instant,
    works: &mut bool,
) -> ErResult<(), SessionErr> {
    let limit = inner.options.max_frame;
    let (mut reader, mut writer) = tokio::io::split(active.stream);

    shared.progress.send_replace(Progress::default());

    let (result, abandoned): (ErResult<(), SessionErr>, bool) = {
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
                        "the actor closed before it answered the update"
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
                        *works |= progress.done > 0;
                        advance(shared, progress);
                    }
                    Message::LatestAnswer { revision, output } => {
                        *works = true;
                        advance(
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
                            // The server ends the session after this, also when there's already a newer value.
                            Err(failure) => er_bail!(
                                (
                                    failure.cause,
                                    "the server answered with a failure",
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

                let Some(update) = shared.encode(revision, codec.encode) else {
                    continue;
                };
                let Some(input) = update.input else {
                    continue;
                };

                let input = match input {
                    Ok(input) => input,
                    Err(error) => {
                        let error = er_new!(
                            (
                                update.outcome,
                                AktorRemoteCause::Codec,
                                "encode latest input"
                            ),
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
                            (
                                update.outcome,
                                AktorRemoteCause::Codec,
                                "encode latest update"
                            ),
                            error
                        );

                        shared.publish(revision, Err(error));
                        continue;
                    }
                };
                let bytes = bytes.compress(inner.options.compress);

                let deadline = match &sent {
                    // A new value doesn't give a stuck actor more time.
                    Some(sent) if sent.done < sent.revision => sent.deadline,
                    // A value that waited while we connected gets the rest of this try.
                    _ => update.deadline.max(until),
                };
                let written = timeout_at(deadline, bytes.write(&mut writer))
                    .await
                    .er((AktorRemoteCause::Timeout, "remote latest write timed out"))?;

                written.er((AktorRemoteCause::Connection, "send latest update"))?;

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
            result = reading => (result, false),
            result = writing => (result, true),
        }
    };
    if abandoned {
        crate::connection::finish(reader.unsplit(writer), inner.options.timeout);
    }
    result
}
