use super::{
    impls::{ServeErr, reply},
    *,
};
use aktor::{
    frame::Payload,
    latest::{SendLatest, Session},
    message::AktorLatestResults,
};

pub struct Latest {
    pub operation: &'static str,
    pub session: [u8; 16],
    pub frames: wire::FrameReader,
    pub errors: ClientFailures,
}

struct Answers<S: 'static, Role: 'static, O> {
    handle: Handle<S, Role>,
    results: AktorLatestResults<O>,
}
impl<S: 'static, Role: 'static, O> Drop for Answers<S, Role, O> {
    fn drop(&mut self) {
        self.handle.cancel(&self.results);
    }
}

pub async fn serve<S: 'static, Role: 'static>(
    mut stream: BufferedStream,
    handle: Handle<S, Role>,
    service: Arc<Service<S>>,
    latest: Latest,
    options: Limits,
    output_limit: usize,
    mut stopping: framing::Stopping,
) -> ErResult<(), ServeErr> {
    let Latest {
        operation,
        session,
        frames,
        errors,
    } = latest;

    reply(
        &mut stream,
        Message::LatestReady { session },
        output_limit,
        &options,
        "open latest session",
    )
    .await?;

    let (progress, mut changes) = watch::channel(wire::Progress::default());
    let finished = progress.clone();
    let (sender, results) = Session::session(
        &handle,
        AktorOperation {
            name: operation,
            caller: service.caller,
        },
        async move |state: &mut S, (revision, input): (u64, Payload<'static>)| {
            let output = service.dispatch(state, operation.to_owned(), input).await;

            finished.send_if_modified(|progress| {
                progress.done = revision;
                progress.seen > revision
            });
            (revision, output)
        },
    );
    let mut answers = Answers { handle, results };
    let udp = matches!(stream.get_ref(), Stream::Udp(_));
    let (mut reader, mut writer) = tokio::io::split(stream);
    let closing = stopping.clone();

    {
        let reading = async {
            let mut sender = Some(sender);
            let mut previous = 0;

            loop {
                let frame = frames.read_idle(&mut reader, options.max_frame, options.io_timeout);
                tokio::pin!(frame);
                let message = tokio::select! {
                    biased;
                    _ = stopping.changed(), if sender.is_some() => {
                        sender.take();
                        frame.await
                    }
                    message = &mut frame => message,
                };
                let Some(message) = message.er_with(|err| (err.cause, "read latest update"))?
                else {
                    return ErOk::<_, ServeErr>(());
                };

                let (identity, revision, input) = match message {
                    Message::Update {
                        session,
                        revision,
                        input,
                    } => (session, revision, input),
                    other => er_bail!(
                        (AktorRemoteCause::Protocol, "read latest update"),
                        other.unexpected("Update")
                    ),
                };

                if identity != session {
                    er_bail!((
                        AktorRemoteCause::Protocol,
                        "update belongs to a different latest session"
                    ));
                }

                if revision <= previous {
                    er_bail!(
                        (
                            AktorRemoteCause::Protocol,
                            "latest revision did not advance"
                        ),
                        RevisionErr::new(previous, revision)
                    );
                }

                let Some(sender) = &sender else { continue };
                previous = revision;
                progress.send_modify(|progress| progress.seen = revision);
                sender.send((revision, input));
            }
        };

        let writing = async {
            loop {
                let answer = tokio::select! {
                    biased;
                    output = answers.results.forward() => match output {
                        Some(Ok((revision, output))) => Message::LatestAnswer {
                            revision,
                            output: service::answer(output, &errors).map(Into::into),
                        },
                        None => {
                            let sending = reply(
                                &mut writer,
                                Message::LatestClosed,
                                output_limit,
                                &options,
                                "close latest session",
                            );
                            return framing::before_close(&closing, sending)
                                .await
                                .er((AktorRemoteCause::Timeout, "close latest session"))?;
                        }
                        Some(Err(error)) => Message::Reject(WireFailure::closed(error, &errors)),
                    },
                    changed = changes.changed() => {
                        changed.er((AktorRemoteCause::Closed, "wait for latest update"))?;
                        Message::LatestProgress(*changes.borrow_and_update())
                    }
                    () = tokio::time::sleep(crate::udp::HEARTBEAT), if udp => Message::Alive,
                };

                let (bytes, failure) = answer::encode(answer, output_limit, &errors)
                    .er((AktorRemoteCause::Codec, "encode latest answer"))?;
                let bytes = bytes.compress(options.compress);

                let sending = framing::write_reply(&mut writer, &bytes, options.io_timeout);
                framing::before_close(&closing, sending)
                    .await
                    .er((
                        AktorRemoteCause::Timeout,
                        "send latest answer while closing",
                    ))?
                    .er_with(|err| (err.cause, "send latest answer"))?;
                if failure.is_some() {
                    return ErOk::<_, ServeErr>(());
                }
            }
        };

        tokio::select! {
            biased;
            result = writing => result?,
            result = reading => return result,
        }
    }

    let stream = reader.unsplit(writer);
    if udp {
        return Ok(());
    }

    let draining = timeout(options.io_timeout, crate::connection::drain(stream));
    framing::before_close(&closing, draining)
        .await
        .er((AktorRemoteCause::Timeout, "drain latest connection"))?
        .er((AktorRemoteCause::Timeout, "drain latest connection"))?
        .er((AktorRemoteCause::Connection, "drain latest connection"))?;

    Ok(())
}

#[derive(Er)]
struct RevisionErr {
    previous: u64,
    received: u64,
}
