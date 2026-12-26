use super::*;
use crate::connection::configure;
use crate::error::{keeps_connection, tries_again};
use crate::udp;
use aktor::dispatch::{OnHandle, OwnedState, ReadState, RemoteCodec, WriteState};
use aktor::frame::Payload;
use er::*;

impl<S: 'static, Role> ReadState<S, Role, OnHandle> for &AktorClient<S, Role> {
    type Lease = OwnedState<S>;
}
impl<S: 'static, Role> WriteState<S, Role, OnHandle> for &AktorClient<S, Role> {
    type Lease = OwnedState<S>;
}

#[derive(Er)]
pub enum AktorClientOptionsError {
    FrameLimit,
    ZeroTimeout,
    ZeroRetryDelay,
    TimeoutOverflow,
    RetryDelayOverflow,
}
impl<S: 'static, Role: 'static> AktorClient<S, Role> {
    /// Only checks the options, you don't connect until the first call.
    pub fn new(
        address: AktorAddress,
        options: AktorClientOptions,
    ) -> Result<Self, (AktorClientOptionsError, String)> {
        wire::validate(options.max_frame).er(AktorClientOptionsError::frame_limit)?;

        if options.timeout.is_zero() {
            er_bail!(AktorClientOptionsError::ZeroTimeout);
        }
        if options.retry_delay.is_zero() {
            er_bail!(AktorClientOptionsError::ZeroRetryDelay);
        }

        let now = Instant::now();
        now.checked_add(options.timeout)
            .er(AktorClientOptionsError::timeout_overflow)?;
        now.checked_add(options.retry_delay)
            .er(AktorClientOptionsError::retry_delay_overflow)?;

        Ok(Self {
            inner: Arc::new(Inner {
                address,
                operations: Operations::for_remote::<S, Role>(),
                connection: Mutex::new(Connection {
                    idle: Vec::new(),
                    next: 1,
                }),
                options,
                frames: wire::FrameReader::default(),
            }),
            state: PhantomData,
        })
    }
}
impl<S, Role> fmt::Debug for AktorClient<S, Role> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AktorClient")
            .field("address", &self.inner.address)
            .field("options", &self.inner.options)
            .finish()
    }
}
impl<S, Role> Clone for AktorClient<S, Role> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            state: PhantomData,
        }
    }
}

impl<S, Role, I: Send, O: 'static, C> Transport<S, I, O, Role, RemoteCodec<C>>
    for &AktorClient<S, Role>
where
    C: Codec<I> + Codec<O>,
{
    type Request = AktorRemoteRequest<I, O, C>;

    fn request(self, operation: AktorOperation, input: I) -> Self::Request {
        AktorRemoteRequest::new(self.inner.clone(), operation, input)
    }
}

impl Inner {
    pub fn take_idle(&self) -> ErResult<Option<Active>, IdleDataErr> {
        let runtime = Handle::current().id();

        loop {
            let Some(mut active) = self.connection.lock().idle.pop() else {
                return Ok(None);
            };

            if active.runtime == runtime && idle(&mut active.stream)? {
                return Ok(Some(active));
            }
        }
    }

    fn keep(&self, active: Active) {
        let mut connection = self.connection.lock();

        if connection.idle.len() < self.options.max_idle {
            connection.idle.push(active);
        }
    }
}

#[derive(Er)]
pub struct OpenErr {
    #[er(fmt_skip)]
    pub cause: AktorRemoteCause,
    pub msg: &'static str,
    #[er(default, fmt_skip)]
    pub refusal: Option<AktorRefusal>,
}
impl Inner {
    pub async fn open(&self) -> ErResult<Active, OpenErr> {
        let mut stream = self
            .connect()
            .await
            .er((AktorRemoteCause::Connection, "connect"))?
            .buffered();

        let hello = Message::Hello {
            version: wire::VERSION,
            operations: self.operations.clone(),
            max_frame: self.options.max_frame as u32,
        };

        wire::write(&mut stream, hello, wire::MAX_HANDSHAKE)
            .await
            .er_with(|err| (err.cause, "send handshake"))?;

        let answer = self
            .frames
            .read_handshake(&mut stream)
            .await
            .er_with(|err| (err.cause, "read handshake"))?
            .er((
                AktorRemoteCause::Connection,
                "server closed during handshake",
            ))?;

        match answer {
            Message::Ready { max_frame } => {
                wire::validate(max_frame as usize)
                    .er((AktorRemoteCause::Protocol, "server frame limit"))?;

                Ok(Active {
                    stream,
                    max_frame: max_frame as usize,
                    runtime: Handle::current().id(),
                })
            }
            Message::Reject(failure) => {
                er_bail!(
                    (
                        failure.cause,
                        "server rejected the handshake",
                        failure.refusal
                    ),
                    failure.received()
                )
            }
            other => er_bail!(
                (AktorRemoteCause::Protocol, "read handshake"),
                other.unexpected("Ready or Reject")
            ),
        }
    }
}

#[derive(Er)]
pub struct ConnectErr {
    pub address: AktorAddress,
}
impl Inner {
    async fn connect(&self) -> ErResult<Stream, ConnectErr> {
        let e = |_| self.address.clone();

        match &self.address {
            #[cfg(unix)]
            AktorAddress::Unix(path) => {
                let stream = tokio::net::UnixStream::connect(path).await.er(e)?;

                Ok(Stream::Unix(stream))
            }
            AktorAddress::Tcp(address) => {
                let stream = tokio::net::TcpStream::connect(address).await.er(e)?;

                configure(&stream).er(e)?;
                Ok(Stream::Tcp(stream))
            }
            AktorAddress::Utp(address) => {
                let stream = udp::Stream::connect(*address).await.er(e)?;

                Ok(Stream::Udp(stream))
            }
        }
    }
}

#[derive(Er)]
pub struct AttemptTimeoutErr {
    pub step: &'static str,
    pub limit: Duration,
}

#[derive(Er)]
pub struct SendErr {
    pub address: ErShared<AktorAddress>,
    pub attempt: usize,
    pub outcome: AktorDeliveryOutcome,
    pub cause: AktorRemoteCause,
    #[er(default, fmt_skip)]
    pub refusal: Option<AktorRefusal>,
    #[er(default, fmt_skip)]
    pub failure_id: Option<aktor::FailureId>,
}
impl Inner {
    pub async fn send(
        &self,
        operation: &'static str,
        input: Vec<u8>,
        mut max_attempts: watch::Receiver<NonZeroUsize>,
    ) -> ErResult<Payload<'static>, SendErr> {
        let mut outcome = AktorDeliveryOutcome::NeverRan;
        let mut earlier = FailedTries::default();
        let mut attempt = 0;
        let address = &self.address;

        Handle::try_current().er((address, attempt, outcome, AktorRemoteCause::Setup))?;

        let last = loop {
            let mut step = "connect";
            let tried = timeout(
                self.options.timeout,
                self.attempt(operation, &input, &mut outcome, &mut step),
            )
            .await;

            attempt += 1;
            let error = match tried {
                Ok(Ok(output)) => return Ok(output),
                Ok(Err(error)) => {
                    let (cause, refusal, failure_id) = error.top.delivery();
                    er_new!(
                        SendErr::new(address, attempt, outcome, cause, refusal, failure_id),
                        error
                    )
                }
                Err(elapsed) => er_new!(
                    (address, attempt, outcome, AktorRemoteCause::Timeout),
                    AttemptTimeoutErr::new(step, self.options.timeout).er_add(elapsed)
                ),
            };

            if !tries_again(error.top.cause, error.top.failure_id) {
                break error;
            }

            tokio::select! {
                biased;
                _ = max_attempts.wait_for(|limit| attempt >= limit.get()) => break error,
                _ = sleep(self.options.retry_delay) => earlier.push(error),
            }
        };

        Err(last.er_add(earlier.first).er_add(earlier.more.into_iter()))
    }
}

#[derive(Er)]
pub enum AttemptErr {
    IdsExhausted,
    IdleData,
    Encode,
    Open {
        #[er(fmt_skip)]
        refusal: Option<AktorRefusal>,
        #[er(fmt_skip)]
        cause: AktorRemoteCause,
    },
    TooLarge {
        size: usize,
        limit: usize,
    },
    Send,
    ReadReply {
        #[er(fmt_skip)]
        cause: AktorRemoteCause,
    },
    Server {
        #[er(fmt_skip)]
        refusal: Option<AktorRefusal>,
        #[er(fmt_skip)]
        cause: AktorRemoteCause,
        #[er(fmt_skip)]
        failure_id: Option<aktor::FailureId>,
    },
    WrongAnswer {
        call: u64,
        received: u64,
    },
    UnexpectedReply,
}
impl AttemptErr {
    fn delivery(
        &self,
    ) -> (
        AktorRemoteCause,
        Option<AktorRefusal>,
        Option<aktor::FailureId>,
    ) {
        match *self {
            Self::IdsExhausted => (AktorRemoteCause::Closed, None, None),
            Self::IdleData | Self::WrongAnswer { .. } | Self::UnexpectedReply => {
                (AktorRemoteCause::Protocol, None, None)
            }
            Self::TooLarge { .. } | Self::Encode => (AktorRemoteCause::Codec, None, None),
            Self::Send => (AktorRemoteCause::Connection, None, None),
            Self::Open { cause, refusal } => (cause, refusal, None),
            Self::ReadReply { cause } => (cause, None, None),
            Self::Server {
                cause,
                refusal,
                failure_id,
            } => (cause, refusal, failure_id),
        }
    }
}
impl Inner {
    async fn attempt(
        &self,
        operation: &str,
        input: &[u8],
        outcome: &mut AktorDeliveryOutcome,
        step: &mut &'static str,
    ) -> ErResult<Payload<'static>, AttemptErr> {
        let id = {
            let mut connection = self.connection.lock();
            let id = connection.next;

            connection.next = id.checked_add(1).er(AttemptErr::ids_exhausted)?;
            id
        };

        // A call takes the connection with it, so a cancelled one closes it and leaves no stale reply behind.
        let cached = self.take_idle().er(AttemptErr::idle_data)?;

        let local_limit = self.options.max_frame;
        let limit = cached
            .as_ref()
            .map_or(local_limit, |active| active.max_frame.min(local_limit));
        let message = Message::Call {
            id,
            operation: operation.into(),
            input: input.into(),
        };

        let bytes = match wire::Frame::encode(message, limit) {
            Ok(bytes) => bytes,
            Err(error) => {
                if let Some(cached) = cached {
                    self.keep(cached);
                }

                er_bail!(AttemptErr::Encode, error);
            }
        };

        let active = match cached {
            Some(stream) => stream,
            None => self
                .open()
                .await
                .er_with(|err| AttemptErr::open(err.refusal, err.cause))?,
        };

        if bytes.len() > active.max_frame {
            let limit = active.max_frame;
            self.keep(active);

            er_bail!(AttemptErr::TooLarge {
                size: bytes.len(),
                limit
            });
        }

        let bytes = bytes.compress(self.options.compress);
        let earlier = *outcome;

        let mut exchange = Exchange {
            client: self,
            active: None,
        };
        let active = exchange.active.insert(active);
        *step = "send the call";
        bytes.write(&mut active.stream).await.er(AttemptErr::send)?;

        drop(bytes);

        *outcome = AktorDeliveryOutcome::MayHaveRun;
        *step = "wait for the reply";

        let output = loop {
            let reply = self
                .frames
                .read(&mut active.stream, self.options.max_frame)
                .await
                .er_with(|err| AttemptErr::ReadReply { cause: err.cause })?;

            match reply {
                Message::Alive => continue,
                Message::Answer { id: answer, output } if answer == id => break output,
                Message::Answer { id: received, .. } => {
                    er_bail!(AttemptErr::wrong_answer(id, received))
                }
                other => er_bail!(AttemptErr::UnexpectedReply, other.unexpected("Answer")),
            }
        };

        let failure = match output {
            Ok(output) => {
                exchange.keep();
                return Ok(output);
            }
            Err(failure) => failure,
        };

        if earlier != AktorDeliveryOutcome::MayHaveRun {
            *outcome = failure.outcome;
        }

        if keeps_connection(failure.cause) {
            exchange.keep();
        }

        er_bail!(
            AttemptErr::Server {
                refusal: failure.refusal,
                cause: failure.cause,
                failure_id: failure.failure_id
            },
            failure.received()
        );
    }
}

impl Exchange<'_> {
    fn keep(&mut self) {
        if let Some(active) = self.active.take() {
            self.client.keep(active);
        }
    }
}
impl Drop for Exchange<'_> {
    fn drop(&mut self) {
        if let Some(active) = self.active.take() {
            crate::connection::finish(active.stream, self.client.options.timeout);
        }
    }
}
