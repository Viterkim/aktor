use super::*;
use crate::connection::AcceptStreamErr;
use std::{collections::HashSet, panic::Location};

#[diagnostic::on_unimplemented(
    message = "aktor-remote can't serve `{Self}`",
    label = "this actor doesn't have its own thread",
    note = "start the actor you serve with `AktorKind::TokioThread` or `AktorKind::StdThread`, only the socket can be a `TokioTask`. `StdThread` needs the `std_thread` feature"
)]
pub trait Endpoint {
    type State: 'static;
    type Role: 'static;
    type Queue: 'static;
    type QueueRole: 'static;

    fn queue(&self) -> Handle<Self::Queue, Self::QueueRole>;
    const RUN: service::Run<Self::Queue>;
}

impl<H: Endpoint> Endpoint for aktor::AktorMain<H> {
    type State = H::State;
    type Role = H::Role;
    type Queue = H::Queue;
    type QueueRole = H::QueueRole;

    fn queue(&self) -> Handle<Self::Queue, Self::QueueRole> {
        H::queue(self)
    }

    const RUN: service::Run<Self::Queue> = H::RUN;
}

impl<S: 'static, Role: 'static> Endpoint for Aktor<S, Role> {
    type State = S;
    type Role = Role;
    type Queue = S;
    type QueueRole = Role;

    fn queue(&self) -> Handle<S, Role> {
        self.clone().into()
    }

    const RUN: service::Run<S> =
        |registry, state, name, input| Box::pin(registry.dispatch(state, name, input));
}

#[cfg(feature = "testing")]
impl<S: 'static, Role: 'static> Endpoint for aktor::testing::Mock<S, Role> {
    type State = S;
    type Role = Role;
    type Queue = aktor::testing::Handlers;
    type QueueRole = ();

    fn queue(&self) -> Handle<Self::Queue> {
        self.handler_queue()
    }

    const RUN: service::Run<Self::Queue> =
        |registry, handlers, name, input| Box::pin(registry.dispatch_mock(handlers, name, input));
}

#[derive(Er, Clone, PartialEq, Eq)]
pub struct ListenError {
    pub cause: Cause,
}
/// Let clients call an actor's `#[aktor(remote)]` functions (or a testing mock's).
///
/// Call it in the `start` of an actor that comes after the one it serves. Closing then stops the
/// clients first, and the actor is still there to answer the calls that already got in.
#[track_caller]
pub fn listen<A: Endpoint>(
    address: ListenAddress,
    actor: &A,
    options: ServerOptions<impl Fn(String) + Send + Sync + 'static>,
) -> impl Future<Output = Result<Address, (ListenError, String)>> {
    // The client's line is in another process, so reports show this one.
    serve(address, actor, options, Location::caller())
}

async fn serve<A: Endpoint>(
    address: ListenAddress,
    actor: &A,
    options: ServerOptions<impl Fn(String) + Send + Sync + 'static>,
    caller: &'static Location<'static>,
) -> Result<Address, (ListenError, String)> {
    let (Some(budget), Ok(_)) = (
        aktor::listener::stop_budget(),
        tokio::runtime::Handle::try_current(),
    ) else {
        panic!(
            "aktor_remote::listen needs a `TokioTask` or `TokioThread` actor, call it in its `start`"
        );
    };

    let ServerOptions {
        max_frame,
        max_connections,
        io_timeout,
        on_client_error,
    } = options;
    let limits = Limits {
        max_frame,
        max_connections,
        io_timeout,
    };
    let listening = open(address, actor, limits, caller).await?;
    let failures = Failures::new(move |error| on_client_error(error.er_report()));
    let address = listening.address.clone();
    let beside_me = listening.handle.beside_me();

    aktor_spawn(
        async move {
            let stopping = aktor_stopping();
            let mut errors = listening.run(stopping.stopped(), budget, failures).await;

            if beside_me {
                // The actor's crash is already in this app's report.
                errors.retain(|error| error.top != ServerFailure::ActorClosed);
            }

            er_all!(ServerError, errors).map(drop).er_split()
        },
        AktorJob::FinishBeforeEnd,
    );

    Ok(address)
}

pub async fn open<A: Endpoint>(
    address: ListenAddress,
    actor: &A,
    options: Limits,
    caller: &'static Location<'static>,
) -> Result<Listening<A::Queue, A::QueueRole>, (ListenError, String)> {
    let registry =
        Registry::for_remote::<A::State, A::Role>().er(|| ListenError::new(Cause::Protocol))?;
    let service = Service {
        operations: registry.signatures().collect(),
        registry,
        run: A::RUN,
        caller,
        #[cfg(test)]
        pending: Arc::new(tokio::sync::Notify::new()),
        #[cfg(test)]
        cancelled: Arc::new(tokio::sync::Notify::new()),
    };

    Listening::bind(address, actor.queue(), options, service)
        .await
        .er_with(|err| ListenError::new(err.cause()))
        .er_split()
}

#[derive(Er)]
pub enum StartErr {
    FrameLimit,
    ConnectionLimit { connections: usize, maximum: usize },
    ZeroTimeout,
    Bind,
}
impl StartErr {
    fn cause(&self) -> Cause {
        match self {
            Self::FrameLimit | Self::ConnectionLimit { .. } | Self::ZeroTimeout => Cause::Protocol,
            Self::Bind => Cause::Connection,
        }
    }
}
impl<S: 'static, Role: 'static> Listening<S, Role> {
    async fn bind(
        address: ListenAddress,
        handle: Handle<S, Role>,
        options: Limits,
        service: Service<S>,
    ) -> ErResult<Self, StartErr> {
        wire::validate(options.max_frame).er(StartErr::frame_limit)?;

        if options.max_connections.get() > tokio::sync::Semaphore::MAX_PERMITS {
            er_bail!(StartErr::ConnectionLimit {
                connections: options.max_connections.get(),
                maximum: tokio::sync::Semaphore::MAX_PERMITS,
            });
        }

        if options.io_timeout.is_zero() {
            er_bail!(StartErr::ZeroTimeout);
        }

        let bind::Bound {
            listener,
            address,
            socket,
        } = bind::bind(&address, &options).await.er(StartErr::bind)?;

        Ok(Self {
            address,
            listener,
            socket,
            handle,
            service: Arc::new(service),
            options,
        })
    }

    pub async fn run(
        self,
        stopping: impl Future<Output = ()>,
        budget: Duration,
        failures: Failures,
    ) -> Vec<ErTree<ServerFailure>> {
        drive(
            self.listener,
            self.handle,
            self.service,
            self.options,
            stopping,
            budget,
            failures.clone(),
        )
        .await;

        if let Some(mut socket) = self.socket
            && let Err(error) = socket.remove()
        {
            failures.record(er_new!(ServerFailure::listener(Cause::Connection), error));
        }

        failures.finish()
    }

    #[cfg(test)]
    pub fn signals(&self) -> (Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>) {
        (self.service.pending.clone(), self.service.cancelled.clone())
    }
}

#[derive(Er)]
pub struct RemoveSocketErr {
    path: PathBuf,
}
impl SocketPath {
    pub fn remove(&mut self) -> ErResult<(), RemoveSocketErr> {
        let Some(path) = self.path.take() else {
            return Ok(());
        };
        let metadata = match std::fs::symlink_metadata(&path) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(error) => er_bail!(path, error),
        };
        if metadata.dev() == self.device && metadata.ino() == self.inode {
            std::fs::remove_file(&path).er(|_| path)?;
        }
        Ok(())
    }
}
impl Drop for SocketPath {
    fn drop(&mut self) {
        let _ = self.remove();
    }
}

async fn drive<S: 'static, Role: 'static>(
    listener: Listener,
    handle: Handle<S, Role>,
    registry: Arc<Service<S>>,
    options: Limits,
    closing: impl Future<Output = ()>,
    budget: Duration,
    errors: Failures,
) {
    let mut closing = core::pin::pin!(closing);
    let (stop, stopping) = watch::channel(false);
    let mut clients = JoinSet::new();
    let capacity = Arc::new(tokio::sync::Semaphore::new(options.max_connections.get()));
    let sessions = Arc::new(super::sessions::Sessions::default());
    {
        let mut accepting = core::pin::pin!(accept(&listener, &errors));

        loop {
            tokio::select! {
                biased;
                () = &mut closing => break,
                () = errors.closure_panicked() => break,
                _ = handle.wait_closing() => {
                    errors.record(er_new!(ServerFailure::ActorClosed));
                    break;
                }
                joined = clients.join_next(), if !clients.is_empty() => {
                    if let Some(Err(error)) = joined {
                        session_lost(error, &errors);
                        break;
                    }
                }
                // Even when we're full, we need one more handshake to replace a `latest` connection.
                accepted = &mut accepting, if clients.len() <= options.max_connections.get() => {
                    let stream = match accepted {
                        Ok(accepted) => accepted,
                        Err(error) => {
                            errors.record(er_new!(ServerFailure::listener(Cause::Connection), error));
                            break;
                        }
                    };

                    accepting.set(accept(&listener, &errors));

                    let handle = handle.clone();
                    let registry = registry.clone();
                    let options = options.clone();
                    let stopping = stopping.clone();
                    let sessions = sessions.clone();
                    let capacity = capacity.clone();
                    let errors = errors.clone();

                    clients.spawn(async move {
                        let served = session(stream, handle, registry, options, stopping, sessions, capacity, errors.clone());

                        if let Err(error) = served.await {
                            errors.record(er_new!(ServerFailure::session(error.top.cause), error));
                        }
                    });
                }
            }
        }
    };

    #[cfg(feature = "udp")]
    let udp = match listener {
        Listener::Udp(socket) => Some(socket),
        listener @ (Listener::Tcp(_) | Listener::Unix(_)) => {
            drop(listener);
            None
        }
    };
    #[cfg(not(feature = "udp"))]
    drop(listener);

    stop.send_replace(true);

    #[cfg(feature = "udp")]
    let stopped = tokio::time::Instant::now();

    let drain = async {
        while let Some(joined) = clients.join_next().await {
            if let Err(error) = joined {
                session_lost(error, &errors);
            }
        }
    };
    let sessions_cut = timeout(budget, drain).await.is_err();

    if sessions_cut {
        clients.abort_all();
        while let Some(joined) = clients.join_next().await {
            if let Err(error) = joined {
                session_lost(error, &errors);
            }
        }
    }

    #[cfg(feature = "udp")]
    if let Some(socket) = udp {
        // The last replies may still need the socket for acknowledgements and retransmission.
        if !sessions_cut {
            socket
                .settle(budget.saturating_sub(stopped.elapsed()))
                .await;
        }

        if let Err(error) = socket.close(budget.saturating_sub(stopped.elapsed())).await {
            errors.record(er_new!(ServerFailure::listener(Cause::Timeout), error));
        }
    }
}

#[derive(Er)]
pub struct AcceptErr;
async fn accept(listener: &Listener, errors: &Failures) -> ErResult<Stream, AcceptErr> {
    loop {
        let error = match listener.accept().await {
            Ok(stream) => return Ok(stream),
            Err(error) => error,
        };
        let backoff = match error.top {
            AcceptStreamErr::Retry => false,
            AcceptStreamErr::Backoff => true,
            AcceptStreamErr::Fatal => er_bail!(AcceptErr, error),
        };

        let failure = if backoff {
            ServerFailure::OutOfResources
        } else {
            ServerFailure::session(Cause::Connection)
        };
        errors.record(er_new!(failure, error));

        if backoff {
            tokio::time::sleep(Duration::from_millis(50)).await;
        } else {
            tokio::task::coop::consume_budget().await;
        }
    }
}

fn session_lost(error: tokio::task::JoinError, errors: &Failures) {
    let failure = if error.is_cancelled() {
        ServerFailure::session(Cause::Timeout)
    } else {
        ServerFailure::listener(Cause::Closed)
    };

    errors.record(er_new!(failure, error));
}

#[derive(Er)]
pub enum HandshakeErr {
    ProtocolMismatch { remote: u32, expected: u32 },
    UnsupportedOperation { operation: String },
    NotHello,
    FrameLimit { limit: u32 },
}
impl HandshakeErr {
    fn reason(&self) -> Rejection {
        match *self {
            Self::ProtocolMismatch { remote, expected } => Rejection::ProtocolMismatch {
                received: remote,
                expected,
            },
            Self::UnsupportedOperation { .. } => Rejection::UnsupportedOperation,
            Self::NotHello => Rejection::ExpectedHello,
            Self::FrameLimit { limit } => Rejection::InvalidFrameLimit { limit },
        }
    }
}

#[derive(Er)]
pub struct ServeErr {
    pub cause: Cause,
    pub msg: &'static str,
}
#[allow(clippy::too_many_arguments)]
async fn session<S: 'static, Role: 'static>(
    stream: Stream,
    handle: Handle<S, Role>,
    registry: Arc<Service<S>>,
    options: Limits,
    mut stopping: watch::Receiver<bool>,
    sessions: Arc<super::sessions::Sessions>,
    capacity: Arc<tokio::sync::Semaphore>,
    errors: Failures,
) -> ErResult<(), ServeErr> {
    if *stopping.borrow() {
        return Ok(());
    }

    let mut stream = stream.buffered();
    let frames = wire::FrameReader::default();
    let hello = tokio::select! {
        _ = stopping.changed() => return Ok(()),
        hello = timeout(options.io_timeout, frames.read_handshake(&mut stream)) => hello,
    };
    let hello = hello.er((Cause::Timeout, "remote handshake timed out"))?;
    let Some(hello) = hello.er_with(|err| (err.cause, "read handshake"))? else {
        return Ok(());
    };

    let mut output_limit = options.max_frame;
    let mut advertised = HashSet::new();
    let mismatch = match hello {
        Message::Hello {
            version,
            operations,
            max_frame,
        } => {
            output_limit = output_limit.min((max_frame as usize).max(wire::MIN_FRAME));
            if max_frame < wire::MIN_FRAME as u32 {
                Some(HandshakeErr::FrameLimit { limit: max_frame })
            } else if version != wire::VERSION {
                Some(HandshakeErr::ProtocolMismatch {
                    remote: version,
                    expected: wire::VERSION,
                })
            } else {
                operations.0.iter().find_map(|signature| {
                    let Some(&name) = registry.operations.get(signature) else {
                        return Some(HandshakeErr::unsupported_operation(preview(signature)));
                    };
                    advertised.insert(name);
                    None
                })
            }
        }
        _ => Some(HandshakeErr::NotHello),
    };

    if let Some(mismatch) = mismatch {
        let mut rejected = WireFailure::rejected(
            AktorDeliveryOutcome::NotAdmitted,
            Cause::Protocol,
            mismatch.reason(),
        );
        let mismatch = er_new!(mismatch);
        rejected.owner_report = Some(mismatch.er_report());
        errors.record(er_new!(ServerFailure::session(Cause::Protocol), mismatch));
        let (bytes, _) = answer::encode(Message::Reject(rejected), output_limit, &errors)
            .er((Cause::Codec, "encode negotiation rejection"))?;
        return wire::write_reply(&mut stream, &bytes, options.io_timeout)
            .await
            .er_with(|err| (err.cause, "send negotiation rejection"));
    }

    reply(
        &mut stream,
        Message::Ready {
            max_frame: options.max_frame as u32,
        },
        output_limit,
        &options,
    )
    .await
    .er_with(|err| (err.cause, "write handshake response"))?;

    let mut slot = capacity.clone().try_acquire_owned().ok();
    let compress = stream.get_ref().compresses();

    loop {
        if *stopping.borrow() {
            return Ok(());
        }

        let Some(message) = (tokio::select! {
            biased;
            _ = stopping.changed() => return Ok(()),
            message = next_frame(&frames, &mut stream, &options, slot.is_some()) => message.er_with(|err| (err.cause, "read next frame"))?,
        }) else {
            return Ok(());
        };

        if slot.is_none() {
            slot = capacity.clone().try_acquire_owned().ok();
        }

        let (operation, id) = match &message {
            Message::Call { operation, id, .. } => (operation.as_ref(), Some(*id)),
            Message::Latest { operation, .. } => (operation.as_str(), None),
            _ => er_bail!(ServeErr::new(Cause::Protocol, "expected remote call")),
        };

        let at_capacity = id.is_some() && slot.is_none();
        let name = match advertised.get(operation) {
            Some(&name) if !at_capacity => name,
            _ => {
                let (cause, reason) = if at_capacity {
                    (Cause::Closed, Rejection::ConnectionLimit)
                } else if registry.resolve(operation).is_some() {
                    (Cause::Protocol, Rejection::UnadvertisedOperation)
                } else {
                    (Cause::Protocol, Rejection::UnknownOperation)
                };
                let error = er_new!(RejectedOperation::new(preview(operation), reason));
                let mut failure =
                    WireFailure::rejected(AktorDeliveryOutcome::NotAdmitted, cause, reason);
                if reason == Rejection::UnadvertisedOperation {
                    failure.owner_report = Some(error.er_report());
                }
                errors.record(er_new!(ServerFailure::session(cause), error));

                let response = match id {
                    Some(id) => Message::Answer {
                        id,
                        output: Err(failure),
                    },
                    None => Message::Reject(failure),
                };
                let (bytes, _) = answer::encode(response, output_limit, &errors)
                    .er((Cause::Codec, "encode operation rejection"))?;
                return wire::write_reply(&mut stream, &bytes, options.io_timeout)
                    .await
                    .er_with(|err| (err.cause, "send operation rejection"));
            }
        };

        if let Message::Latest {
            session,
            generation,
            ..
        } = message
        {
            let claim = tokio::select! {
                biased;
                _ = stopping.changed() => return Ok(()),
                claim = sessions.claim(session, generation, &mut slot) => claim,
            };
            let claim = match claim {
                Ok(claim) => claim,
                Err(error) => {
                    let rejected = WireFailure::rejected(
                        AktorDeliveryOutcome::NotAdmitted,
                        error.top.cause(),
                        error.top.reason(),
                    );
                    errors.record(er_new!(ServerFailure::session(error.top.cause()), error));
                    return reply(
                        &mut stream,
                        Message::Reject(rejected),
                        output_limit,
                        &options,
                    )
                    .await
                    .er_with(|err| (err.cause, "reject latest session"));
                }
            };
            let mut claim = match claim {
                Claimed::Running(claim) => claim,
                Claimed::Replaced => return Ok(()),
                Claimed::Expired => {
                    reply(&mut stream, Message::LatestExpired, output_limit, &options)
                        .await
                        .er_with(|err| (err.cause, "reply to request"))?;

                    continue;
                }
            };

            #[cfg(test)]
            let cancelled = registry.cancelled.clone();

            let latest = super::latest::Latest {
                operation: name,
                session: claim.session,
                frames,
                errors,
            };
            let result = tokio::select! {
                biased;
                _ = claim.cancel.changed() => Ok(()),
                result = super::latest::serve(stream, handle, registry, latest, options, output_limit, stopping) => result.er_with(|err| (err.cause, "serve latest session")),
            };

            drop(claim);

            #[cfg(test)]
            cancelled.notify_one();

            return result;
        }

        let Message::Call {
            id,
            operation,
            input,
        } = message
        else {
            er_bail!(ServeErr::new(Cause::Protocol, "expected remote call"));
        };

        #[cfg(test)]
        registry.pending.notify_one();
        #[cfg(test)]
        let cancelled = registry.cancelled.clone();

        let registry = registry.clone();
        let request = call_async(
            &handle,
            AktorOperation {
                name,
                caller: registry.caller,
            },
            async move |state: &mut S, ()| {
                registry
                    .dispatch(state, operation.into_owned(), input)
                    .await
            },
            (),
        );

        let admitted = tokio::select! {
            biased;
            result = disconnected(&mut stream) => {
                #[cfg(test)]
                cancelled.notify_one();

                return result.er_with(|err| (err.cause, "wait for admission"));
            },
            _ = stopping.changed() => Err((er_new!(aktor::message::RemoteDeliveryError { outcome: AktorDeliveryOutcome::NotAdmitted, cause: aktor::message::RemoteDeliveryCause::Local }).er_split(), None)),
            reply = request.forward() => reply,
        };

        let output = match admitted {
            Ok(admitted) => tokio::select! {
                biased;
                result = disconnected(&mut stream) => {
                    return result.er_with(|err| (err.cause, "wait for reply"));
                }
                output = admitted.forward() => match output {
                    Ok(output) => service::answer(output, &errors),
                    Err(error) => Err(WireFailure::closed(error, Rejection::ActorClosed)),
                },
            },
            Err(error) => Err(WireFailure::closed(error, Rejection::AdmissionRefused)),
        };

        let answer = Message::Answer {
            id,
            output: output.map(Into::into),
        };
        let (bytes, failure) =
            answer::encode(answer, output_limit, &errors).er((Cause::Codec, "encode answer"))?;
        let bytes = bytes.compress(compress);

        wire::write_reply(&mut stream, &bytes, options.io_timeout)
            .await
            .er_with(|err| (err.cause, "send answer"))?;

        if let Some(failure) = failure {
            match failure.cause {
                Cause::Closed | Cause::Protocol => return Ok(()),
                Cause::Connection | Cause::Timeout | Cause::Codec => {}
            }
        }
    }
}

#[derive(Er)]
struct NextFrameErr {
    cause: Cause,
}
async fn next_frame(
    frames: &wire::FrameReader,
    stream: &mut BufferedStream,
    options: &Limits,
    slot: bool,
) -> ErResult<Option<Message<'static>>, NextFrameErr> {
    let frame = frames.read_idle(stream, options.max_frame, options.io_timeout);

    let frame = match slot {
        true => frame.await,
        false => timeout(options.io_timeout, frame)
            .await
            .er(Cause::Timeout)?,
    };

    frame.er_with(|err| err.cause)
}

#[derive(Er)]
struct RejectedOperation {
    operation: String,
    reason: Rejection,
}

#[derive(Er)]
pub struct ReplyErr {
    pub cause: Cause,
}
pub async fn reply<W: tokio::io::AsyncWrite + Unpin>(
    stream: &mut W,
    message: Message<'_>,
    limit: usize,
    options: &Limits,
) -> ErResult<(), ReplyErr> {
    let bytes = wire::Frame::encode(message, limit).er(Cause::Codec)?;

    wire::write_reply(stream, &bytes, options.io_timeout)
        .await
        .er_with(|err| err.cause)
}

#[derive(Er)]
struct DisconnectErr {
    cause: Cause,
}
async fn disconnected<R: tokio::io::AsyncRead + Unpin>(
    stream: &mut R,
) -> ErResult<(), DisconnectErr> {
    use tokio::io::AsyncReadExt;

    let mut byte = [0];
    let read = stream.read(&mut byte).await.er(Cause::Connection)?;
    if read != 0 {
        er_bail!(Cause::Protocol);
    }

    Ok(())
}
