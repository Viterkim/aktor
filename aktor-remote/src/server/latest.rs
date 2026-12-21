use super::{impls::reply, *};
use aktor::{
    frame::Payload,
    latest::{SendLatest, Session},
};

pub struct Latest {
    pub operation: &'static str,
    pub session: [u8; 16],
    pub frames: wire::FrameReader,
    pub errors: Failures,
}

#[derive(Er)]
pub struct ServeLatestErr {
    pub cause: Cause,
    pub msg: &'static str,
}
pub async fn serve<S: 'static, Role: 'static>(
    mut stream: BufferedStream,
    handle: Handle<S, Role>,
    registry: Arc<Service<S>>,
    latest: Latest,
    options: Limits,
    output_limit: usize,
    mut stopping: watch::Receiver<bool>,
) -> ErResult<(), ServeLatestErr> {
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
    )
    .await
    .er_with(|err| (err.cause, "open latest session"))?;

    let service = registry.clone();
    let (sender, mut results) = Session::session(
        &handle,
        AktorOperation {
            name: operation,
            caller: registry.caller,
        },
        async move |state: &mut S, (revision, input): (u64, Payload<'static>)| {
            let output = service.dispatch(state, operation.to_owned(), input).await;

            (revision, output)
        },
    );
    let compress = stream.get_ref().compresses();
    let (mut reader, mut writer) = tokio::io::split(stream);
    let (seen, mut acknowledgements) = watch::channel(0);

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
                    return ErOk::<_, ServeLatestErr>(());
                };

                let Message::Update {
                    session: identity,
                    revision,
                    input,
                } = message
                else {
                    er_bail!(ServeLatestErr::new(
                        Cause::Protocol,
                        "expected latest update"
                    ));
                };

                if identity != session {
                    er_bail!(ServeLatestErr::new(
                        Cause::Protocol,
                        "update belongs to a different latest session"
                    ));
                }

                if revision <= previous {
                    er_bail!(
                        ServeLatestErr::new(Cause::Protocol, "latest revision did not advance"),
                        RevisionErr::new(previous, revision)
                    );
                }

                let Some(sender) = &sender else { continue };
                sender.send((revision, input));
                previous = revision;
                seen.send_replace(revision);
            }
        };

        let writing = async {
            loop {
                let answer = tokio::select! {
                    biased;
                    output = results.forward() => match output {
                        Some(Ok((revision, output))) => Message::LatestAnswer { revision, output: service::answer(output, &errors).map(Into::into) },
                        None => return reply(&mut writer, Message::LatestClosed, output_limit, &options)
                            .await
                            .er_with(|err| (err.cause, "close latest session")),
                        Some(Err(error)) => Message::Reject(WireFailure::closed(error, Rejection::ActorClosed)),
                    },
                    changed = acknowledgements.changed() => {
                        changed.er((Cause::Closed, "wait for latest update"))?;
                        Message::LatestSeen { revision: *acknowledgements.borrow_and_update() }
                    }
                };

                let (bytes, failure) = answer::encode(answer, output_limit, &errors)
                    .er((Cause::Codec, "encode latest answer"))?;
                let bytes = bytes.compress(compress);

                wire::write_reply(&mut writer, &bytes, options.io_timeout)
                    .await
                    .er_with(|err| (err.cause, "send latest answer"))?;
                if failure.is_some() {
                    return ErOk::<_, ServeLatestErr>(());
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
    match stream.get_ref() {
        Stream::Tcp(_) | Stream::Unix(_) => {
            timeout(options.io_timeout, crate::connection::drain(stream))
                .await
                .er((Cause::Timeout, "drain latest connection"))?
                .er((Cause::Connection, "drain latest connection"))?;
        }
        #[cfg(feature = "udp")]
        Stream::Udp(_) => {}
    }

    Ok(())
}

#[derive(Er)]
struct RevisionErr {
    previous: u64,
    received: u64,
}
