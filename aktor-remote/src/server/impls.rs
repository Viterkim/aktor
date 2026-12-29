use super::{sessions::Sessions, *};
use crate::{error::can_reuse_connection, udp};
use std::{
    collections::{HashMap, HashSet},
    io,
    panic::Location,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWrite},
    sync::Semaphore,
};
use tracing::debug;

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
pub enum AktorListenError {
    /// Invalid options, invalid remote functions or a call outside an actor running on Tokio.
    Setup,
    Bind {
        address: AktorAddress,
        /// `AddrInUse` for an address with another listener.
        kind: io::ErrorKind,
    },
}

/// Serve an actor's `#[aktor(remote)]` functions or a testing `Mock`. Returns the bound address.
///
/// Call this in the `start` of a `TokioTask` or `TokioThread` after starting the actor.
/// The listener then closes first so the actor can finish queued calls.
#[track_caller]
pub fn listen<A: Endpoint>(
    address: AktorListenAddress,
    actor: &A,
    options: AktorListenOptions<impl Fn((AktorClientFailure, String)) + Send + Sync + 'static>,
) -> impl Future<Output = Result<AktorAddress, (AktorListenError, String)>> {
    serve(address, actor, options, Location::caller())
}

async fn serve<A: Endpoint>(
    address: AktorListenAddress,
    actor: &A,
    options: AktorListenOptions<impl Fn((AktorClientFailure, String)) + Send + Sync + 'static>,
    caller: &'static Location<'static>,
) -> Result<AktorAddress, (AktorListenError, String)> {
    let (Some(budget), Ok(_)) = (
        aktor::listener::stop_budget(),
        tokio::runtime::Handle::try_current(),
    ) else {
        er_bail!(
            AktorListenError::Setup,
            "aktor_remote::listen needs a `TokioTask` or `TokioThread` actor, call it in its `start`"
        );
    };

    let AktorListenOptions {
        max_frame,
        compress,
        max_connections,
        io_timeout,
        on_client_error,
    } = options;
    let limits = Limits {
        max_frame,
        compress,
        max_connections,
        io_timeout,
    };
    let listening = open(address, actor, limits, caller).await?;
    let failures =
        Failures::new(move |error| on_client_error((error.top.clone(), error.er_report())));
    let address = listening.address.clone();
    let report_address = address.clone();
    let same_group = listening.handle.beside_me();

    aktor_spawn(
        async move {
            let stopping = aktor_stopping();
            let mut errors = listening.run(stopping.stopped(), budget, failures).await;

            if same_group {
                errors.retain(|error| error.top != ServerFailure::ActorClosed);
            }

            er_all!(|| ServerError::new(report_address), errors).map(drop)
        },
        AktorAtStop::MustFinish,
        AktorIfItEnds::OwnerFails,
    );

    Ok(address)
}

pub async fn open<A: Endpoint>(
    address: AktorListenAddress,
    actor: &A,
    options: Limits,
    caller: &'static Location<'static>,
) -> Result<Listening<A::Queue, A::QueueRole>, (AktorListenError, String)> {
    let registry = AktorRegistry::for_remote::<A::State, A::Role>().er(AktorListenError::setup)?;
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

    let requested = AktorAddress::from(&address);
    let bound = Listening::bind(address, actor.queue(), options, service).await;
    Ok(bound.er_with_tree(|tree| StartErr::listen_error(tree, requested))?)
}

#[derive(Er)]
pub enum StartErr {
    FrameLimit,
    ConnectionLimit { connections: usize, maximum: usize },
    ZeroIoTimeout,
    Bind,
}
impl StartErr {
    fn listen_error(tree: &ErTree<Self>, address: AktorAddress) -> AktorListenError {
        match tree.top {
            Self::FrameLimit | Self::ConnectionLimit { .. } | Self::ZeroIoTimeout => {
                AktorListenError::Setup
            }
            Self::Bind => {
                let kind = tree
                    .er_find::<io::Error>()
                    .map_or(io::ErrorKind::Other, io::Error::kind);
                AktorListenError::Bind { address, kind }
            }
        }
    }
}
impl<S: 'static, Role: 'static> Listening<S, Role> {
    async fn bind(
        address: AktorListenAddress,
        handle: Handle<S, Role>,
        options: Limits,
        service: Service<S>,
    ) -> ErResult<Self, StartErr> {
        wire::validate(options.max_frame).er(StartErr::frame_limit)?;

        if options.max_connections.get() > Semaphore::MAX_PERMITS {
            er_bail!(StartErr::ConnectionLimit {
                connections: options.max_connections.get(),
                maximum: Semaphore::MAX_PERMITS,
            });
        }

        if options.io_timeout.is_zero() {
            er_bail!(StartErr::ZeroIoTimeout);
        }

        let bind::Bound {
            listener,
            address,
            #[cfg(unix)]
            socket,
        } = bind::bind(&address, &options).await.er(StartErr::bind)?;

        Ok(Self {
            address,
            listener,
            #[cfg(unix)]
            socket,
            handle,
            service: Arc::new(service),
            options,
        })
    }

    pub async fn run(
        self,
        stopping: impl Future<Output = ()>,
        budget: aktor::AktorLimit,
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

        #[cfg(unix)]
        if let Some(mut socket) = self.socket
            && let Err(error) = socket.remove()
        {
            failures.record(er_new!(
                ServerFailure::listener(AktorRemoteCause::Connection),
                error
            ));
        }

        failures.finish()
    }

    #[cfg(test)]
    pub fn signals(&self) -> (Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>) {
        (self.service.pending.clone(), self.service.cancelled.clone())
    }
}

#[cfg(unix)]
#[derive(Er)]
pub struct RemoveSocketErr {
    path: PathBuf,
}
#[cfg(unix)]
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
#[cfg(unix)]
impl Drop for SocketPath {
    fn drop(&mut self) {
        let _ = self.remove();
    }
}

async fn drive<S: 'static, Role: 'static>(
    listener: Listener,
    handle: Handle<S, Role>,
    service: Arc<Service<S>>,
    options: Limits,
    closing: impl Future<Output = ()>,
    budget: aktor::AktorLimit,
    errors: Failures,
) {
    let mut closing = core::pin::pin!(closing);
    let (stop, stopping) = watch::channel(None);
    let mut clients = JoinSet::new();
    let mut connected = HashMap::new();
    let capacity = Arc::new(Semaphore::new(options.max_connections.get()));
    let sessions = Sessions::default();

    {
        let mut accepting = core::pin::pin!(accept(&listener, &errors));

        loop {
            tokio::select! {
                biased;
                () = &mut closing => break,
                () = errors.callback_panicked.notified() => break,
                _ = handle.wait_closing() => {
                    errors.record(er_new!(ServerFailure::ActorClosed));
                    break;
                }
                joined = clients.join_next_with_id(), if !clients.is_empty() => {
                    match joined {
                        Some(Ok((id, served))) => {
                            connected.remove(&id);
                            if let Err(panics) = served {
                                report_session_panic(panics, &errors);
                                break;
                            }
                        }
                        Some(Err(error)) => {
                            report_join_error(error, &errors);
                            break;
                        }
                        None => {}
                    }
                }
                // `<` would lock out a `latest` client trying to replace its own connection.
                accepted = &mut accepting, if clients.len() <= options.max_connections.get() => {
                    let (stream, client) = match accepted {
                        Ok(accepted) => accepted,
                        Err(error) => {
                            errors.record(er_new!(
                                ServerFailure::listener(AktorRemoteCause::Connection),
                                error
                            ));
                            break;
                        }
                    };

                    accepting.set(accept(&listener, &errors));

                    let handle = handle.clone();
                    let service = service.clone();
                    let options = options.clone();
                    let stopping = stopping.clone();
                    let sessions = sessions.clone();
                    let capacity = capacity.clone();
                    let errors = ClientFailures {
                        all: errors.clone(),
                        client: client.clone(),
                    };

                    let task = clients.spawn(async move {
                        let session = serve_session(
                            stream,
                            handle,
                            service,
                            options,
                            stopping,
                            sessions,
                            capacity,
                            errors.clone(),
                        );

                        match Caught::new(session).await {
                            Ok(Ok(())) => {}
                            Ok(Err(error)) => errors.session(error.top.cause, error),
                            Err(payload) => return Err(panic_report(payload)),
                        }
                        Ok(())
                    });
                    connected.insert(task.id(), client);
                }
            }
        }
    };

    let udp = match listener {
        Listener::Udp(socket) => Some(socket),
        #[cfg(unix)]
        Listener::Unix(listener) => {
            drop(listener);
            None
        }
        Listener::Tcp(listener) => {
            drop(listener);
            None
        }
    };

    let stopped = tokio::time::Instant::now();
    let budget = aktor::listener::stop_budget().unwrap_or(budget);

    stop.send_replace(Some(match budget {
        aktor::AktorLimit::For(grace) => grace / 2,
        aktor::AktorLimit::Wait => Duration::MAX,
    }));

    let drain = async {
        while let Some(joined) = clients.join_next().await {
            match joined {
                Ok(Ok(())) => {}
                Ok(Err(panics)) => report_session_panic(panics, &errors),
                Err(error) => report_join_error(error, &errors),
            }
        }
    };
    let drain_timeout = match budget {
        aktor::AktorLimit::For(grace) => timeout(grace, drain).await.is_err().then_some(grace),
        aktor::AktorLimit::Wait => {
            drain.await;
            None
        }
    };

    if let Some(grace) = drain_timeout {
        clients.abort_all();
        while let Some(joined) = clients.join_next().await {
            let error = match joined {
                Ok(Ok(())) => continue,
                Ok(Err(panics)) => {
                    report_session_panic(panics, &errors);
                    continue;
                }
                Err(error) => error,
            };

            match connected.remove(&error.id()) {
                Some(client) if error.is_cancelled() => errors.record_client(er_new!(
                    AktorClientFailure::session(client, AktorRemoteCause::Timeout),
                    CutAtCloseErr::new(grace)
                )),
                _ => report_join_error(error, &errors),
            }
        }
    }

    if let Some(socket) = udp {
        let remaining = || match budget {
            aktor::AktorLimit::For(grace) => Some(grace.saturating_sub(stopped.elapsed())),
            aktor::AktorLimit::Wait => None,
        };

        if drain_timeout.is_none() {
            socket.wait_for_fin(remaining()).await;
        }

        if let Err(error) = socket.close(remaining()).await {
            errors.record(er_new!(
                ServerFailure::listener(AktorRemoteCause::Timeout),
                error
            ));
        }
    }
}

#[derive(Er)]
pub struct AcceptErr;
async fn accept(
    listener: &Listener,
    errors: &Failures,
) -> ErResult<(Stream, AktorPeer), AcceptErr> {
    let mut reported_backoff = false;

    loop {
        let error = match listener.accept().await {
            Ok(accepted) => return Ok(accepted),
            Err(error) => error,
        };
        let backoff = match error.top {
            AcceptStreamErr::Retry => {
                errors.record_client(er_new!(AktorClientFailure::NotAccepted, error));
                false
            }
            AcceptStreamErr::Forbidden => {
                errors.record_client(er_new!(AktorClientFailure::NotAccepted, error));
                true
            }
            AcceptStreamErr::Backoff => {
                let error = error.er_share();

                if !reported_backoff {
                    reported_backoff = true;
                    errors.record_client(er_new!(AktorClientFailure::NotAccepted, [error.clone()]));
                }

                errors.record(er_new!(ServerFailure::OutOfResources, [error]));
                true
            }
            AcceptStreamErr::Fatal => er_bail!(AcceptErr, error),
        };

        if backoff {
            tokio::time::sleep(Duration::from_millis(50)).await;
        } else {
            tokio::task::coop::consume_budget().await;
        }
    }
}

#[derive(Er)]
struct CutAtCloseErr {
    after: Duration,
}

fn report_join_error(error: tokio::task::JoinError, errors: &Failures) {
    errors.record(er_new!(
        ServerFailure::listener(AktorRemoteCause::Closed),
        error
    ));
}

fn report_session_panic(panics: Vec<Panicked>, errors: &Failures) {
    errors.record(er_new!(
        ServerFailure::listener(AktorRemoteCause::Crashed),
        panics
    ));
}

#[derive(Er)]
pub enum HandshakeErr {
    ProtocolMismatch { remote: u32, expected: u32 },
    UnsupportedOperation { different: String },
    NotHello { received: &'static str },
    FrameLimit { limit: u32 },
}
impl HandshakeErr {
    fn refusal(&self) -> AktorRefusal {
        match *self {
            Self::ProtocolMismatch { remote, expected } => AktorRefusal::ProtocolMismatch {
                received: remote,
                expected,
            },
            Self::UnsupportedOperation { .. } => AktorRefusal::UnsupportedOperation,
            Self::NotHello { .. } => AktorRefusal::ExpectedHello,
            Self::FrameLimit { limit } => AktorRefusal::InvalidFrameLimit { limit },
        }
    }
}

#[derive(Er)]
pub struct ServeErr {
    #[er(fmt_skip)]
    pub cause: AktorRemoteCause,
    pub msg: &'static str,
}
#[allow(clippy::too_many_arguments)]
async fn serve_session<S: 'static, Role: 'static>(
    stream: Stream,
    handle: Handle<S, Role>,
    service: Arc<Service<S>>,
    options: Limits,
    mut stopping: framing::Stopping,
    sessions: Sessions,
    capacity: Arc<Semaphore>,
    errors: ClientFailures,
) -> ErResult<(), ServeErr> {
    if stopping.borrow().is_some() {
        return Ok(());
    }

    let mut stream = stream.buffered();
    let frames = wire::FrameReader::default();
    let limit = if stream.get_ref().is_half_open() {
        options.io_timeout.max(udp::HALF_OPEN)
    } else {
        options.io_timeout
    };
    let hello = tokio::select! {
        _ = stopping.changed() => return Ok(()),
        hello = timeout(limit, frames.read_handshake(&mut stream)) => hello,
    };
    let hello = hello.er((AktorRemoteCause::Timeout, "remote handshake timed out"))?;
    let hello = match hello {
        Err(error) if stream.get_ref().is_half_open() => {
            debug!("{:?} never answered: {}", errors.client, error.er_report());
            return Ok(());
        }
        hello => hello.er_with(|err| (err.cause, "read handshake"))?,
    };
    let Some(hello) = hello else {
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
                    let Some(&name) = service.operations.get(signature) else {
                        let difference = service.registry.difference(signature);
                        let description = preview(&difference, 512).into_owned();
                        return Some(HandshakeErr::unsupported_operation(description));
                    };
                    advertised.insert(name);
                    None
                })
            }
        }
        other => Some(HandshakeErr::not_hello(other.unexpected("Hello").received)),
    };

    if let Some(mismatch) = mismatch {
        let mut refused = WireFailure::refused(AktorRemoteCause::Protocol, mismatch.refusal());
        let mismatch = er_new!(mismatch);
        refused.owner_report = Some(mismatch.er_report());

        errors.session(AktorRemoteCause::Protocol, mismatch);
        let (bytes, _) = answer::encode(Message::Reject(refused), output_limit, &errors)
            .er((AktorRemoteCause::Codec, "encode negotiation rejection"))?;
        return framing::write_reply(&mut stream, &bytes, options.io_timeout)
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
        "write handshake response",
    )
    .await?;

    let mut slot = capacity.clone().try_acquire_owned().ok();

    loop {
        if stopping.borrow().is_some() {
            return Ok(());
        }

        let Some(message) = (tokio::select! {
            biased;
            _ = stopping.changed() => return Ok(()),
            message = next_frame(&frames, &mut stream, &options, slot.is_some()) => message?,
        }) else {
            return Ok(());
        };

        if slot.is_none() {
            slot = capacity.clone().try_acquire_owned().ok();
        }

        let (operation, id) = match &message {
            Message::Call { operation, id, .. } => (operation.as_ref(), Some(*id)),
            Message::Latest { operation, .. } => (operation.as_str(), None),
            other => er_bail!(
                (AktorRemoteCause::Protocol, "read next frame"),
                other.unexpected("Call or Latest")
            ),
        };

        let at_capacity = id.is_some() && slot.is_none();
        let name = match advertised.get(operation) {
            Some(&name) if !at_capacity => name,
            _ => {
                let (cause, refusal) = if at_capacity {
                    (AktorRemoteCause::Closed, AktorRefusal::ConnectionLimit)
                } else if service.registry.resolve(operation).is_some() {
                    (
                        AktorRemoteCause::Protocol,
                        AktorRefusal::UnadvertisedOperation,
                    )
                } else {
                    (AktorRemoteCause::Protocol, AktorRefusal::UnknownOperation)
                };
                let error = er_new!(RefusedOperation::new(preview(operation, 128), refusal));
                let mut failure = WireFailure::refused(cause, refusal);
                if refusal == AktorRefusal::UnadvertisedOperation {
                    failure.owner_report = Some(error.er_report());
                }
                errors.session(cause, error);

                let response = match id {
                    Some(id) => Message::Answer {
                        id,
                        output: Err(failure),
                    },
                    None => Message::Reject(failure),
                };
                let (bytes, _) = answer::encode(response, output_limit, &errors)
                    .er((AktorRemoteCause::Codec, "encode operation rejection"))?;
                return framing::write_reply(&mut stream, &bytes, options.io_timeout)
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
            let mut claim = match claim {
                Err(error) => {
                    let refused = error.top.rejection();
                    errors.session(refused.cause, error);
                    return reply(
                        &mut stream,
                        Message::Reject(refused),
                        output_limit,
                        &options,
                        "reject latest session",
                    )
                    .await;
                }
                Ok(Claimed::Running(claim)) => claim,
                Ok(Claimed::Replaced) => return Ok(()),
                Ok(Claimed::Expired) => {
                    reply(
                        &mut stream,
                        Message::LatestExpired,
                        output_limit,
                        &options,
                        "answer an expired latest session",
                    )
                    .await?;

                    continue;
                }
            };

            #[cfg(test)]
            let cancelled = service.cancelled.clone();

            let latest = latest::Latest {
                operation: name,
                session: claim.session,
                frames,
                errors,
            };
            let result = tokio::select! {
                biased;
                _ = claim.cancel.changed() => Ok(()),
                result = latest::serve(
                    stream, handle, service, latest, options, output_limit, stopping,
                ) => result.er_with(|err| (err.cause, "serve latest session")),
            };

            drop(claim);

            #[cfg(test)]
            cancelled.notify_one();

            return result;
        }

        let (id, operation, input) = match message {
            Message::Call {
                id,
                operation,
                input,
            } => (id, operation, input),
            other => er_bail!(
                (AktorRemoteCause::Protocol, "read next frame"),
                other.unexpected("Call")
            ),
        };

        #[cfg(test)]
        service.pending.notify_one();
        #[cfg(test)]
        let cancelled = service.cancelled.clone();

        let request_service = service.clone();
        let request = call_async(
            &handle,
            AktorOperation {
                name,
                caller: service.caller,
            },
            async move |state: &mut S, ()| {
                request_service
                    .dispatch(state, operation.into_owned(), input)
                    .await
            },
            (),
        );

        let admitted = tokio::select! {
            biased;
            result = disconnected(&mut stream, output_limit, &options, "wait for admission") => {
                #[cfg(test)]
                cancelled.notify_one();

                return result;
            },
            _ = stopping.changed() => Err(handle.refused_call()),
            admitted = request.admitted() => admitted,
        };

        let output = match admitted {
            Ok(admitted) => tokio::select! {
                biased;
                result = disconnected(&mut stream, output_limit, &options, "wait for reply") => {
                    #[cfg(test)]
                    cancelled.notify_one();

                    return result;
                },
                output = admitted.forward() => match output {
                    Ok(output) => service::answer(output, &errors),
                    Err(error) => Err(WireFailure::closed(error, &errors)),
                },
            },
            Err(error) => {
                let mut failure = WireFailure::closed(error, &errors);
                if !handle.is_closing() {
                    failure.refusal = Some(AktorRefusal::ServerClosed);
                }
                Err(failure)
            }
        };

        let answer = Message::Answer {
            id,
            output: output.map(Into::into),
        };
        let (bytes, failure) = answer::encode(answer, output_limit, &errors)
            .er((AktorRemoteCause::Codec, "encode answer"))?;
        let bytes = bytes.compress(options.compress);

        let sending = framing::write_reply(&mut stream, &bytes, options.io_timeout);
        framing::before_close(&stopping, sending)
            .await
            .er((AktorRemoteCause::Timeout, "send answer while closing"))?
            .er_with(|err| (err.cause, "send answer"))?;

        if failure.is_some_and(|failure| !can_reuse_connection(failure.cause)) {
            return Ok(());
        }
    }
}

async fn next_frame(
    frames: &wire::FrameReader,
    stream: &mut BufferedStream,
    options: &Limits,
    has_slot: bool,
) -> ErResult<Option<Message<'static>>, ServeErr> {
    if has_slot && matches!(stream.get_ref(), Stream::Udp(_)) {
        match timeout(udp::IDLE, stream.fill_buf()).await {
            Ok(read) => read.er((AktorRemoteCause::Connection, "read next frame"))?,
            Err(_) => return Ok(None),
        };
    }

    let frame = frames.read_idle(stream, options.max_frame, options.io_timeout);

    let frame = if has_slot {
        frame.await
    } else {
        timeout(options.io_timeout, frame).await.er((
            AktorRemoteCause::Timeout,
            "server is full, wait for the first call",
        ))?
    };

    frame.er_with(|err| (err.cause, "read next frame"))
}

#[derive(Er)]
struct RefusedOperation {
    operation: String,
    refusal: AktorRefusal,
}

pub async fn reply<W: AsyncWrite + Unpin>(
    stream: &mut W,
    message: Message<'_>,
    limit: usize,
    options: &Limits,
    msg: &'static str,
) -> ErResult<(), ServeErr> {
    let bytes = wire::Frame::encode(message, limit).er((AktorRemoteCause::Codec, msg))?;

    framing::write_reply(stream, &bytes, options.io_timeout)
        .await
        .er_with(|err| (err.cause, msg))
}

async fn disconnected(
    stream: &mut BufferedStream,
    limit: usize,
    options: &Limits,
    msg: &'static str,
) -> ErResult<(), ServeErr> {
    let udp = matches!(stream.get_ref(), Stream::Udp(_));
    let mut byte = [0];
    let read = loop {
        tokio::select! {
            read = stream.read(&mut byte) => break read.er((AktorRemoteCause::Connection, msg))?,
            () = tokio::time::sleep(udp::HEARTBEAT), if udp => {
                reply(stream, Message::Alive, limit, options, msg).await?;
            }
        }
    };

    if read != 0 {
        er_bail!((AktorRemoteCause::Protocol, msg), IdleDataErr::new(byte));
    }

    Ok(())
}
