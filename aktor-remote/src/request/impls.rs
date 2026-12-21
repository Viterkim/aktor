use super::*;
use aktor::call::RetryRequest;

#[derive(Er)]
pub enum RetryOptionsErr {
    ZeroTimeout,
    DeadlineOverflow { timeout: Duration },
}
impl AktorRetryOptions {
    pub(crate) fn deadline(
        self,
        started: tokio::time::Instant,
    ) -> ErResult<tokio::time::Instant, RetryOptionsErr> {
        if self.timeout.is_zero() {
            er_bail!(RetryOptionsErr::ZeroTimeout);
        }

        started
            .checked_add(self.timeout)
            .er(|| RetryOptionsErr::deadline_overflow(self.timeout))
    }
}

impl<I, O, C> Unpin for Request<I, O, C> {}
impl<I, O, C> Request<I, O, C> {
    pub(crate) fn new(inner: Arc<Inner>, operation: AktorOperation, input: I) -> Self {
        let timeout = inner.options.timeout;

        Self {
            inner,
            operation,
            input: Some(input),
            options: watch::channel(AktorRetryOptions {
                attempts: core::num::NonZeroUsize::MIN,
                timeout,
            })
            .0,
            running: None,
            codec: PhantomData,
        }
    }

    pub fn retry(self, options: AktorRetryOptions) -> Self {
        self.options.send_replace(options);
        self
    }
}

#[derive(Er)]
pub enum RequestErr {
    Input {
        operation: &'static str,
        cause: Cause,
    },
    DecodeReply {
        operation: &'static str,
    },
    Call {
        operation: &'static str,
        #[er(fmt_skip)]
        outcome: AktorDeliveryOutcome,
        #[er(fmt_skip)]
        cause: Cause,
        #[er(fmt_skip)]
        rejection: Option<crate::Rejection>,
    },
}
impl RequestErr {
    fn delivery(&self) -> crate::AktorDeliveryError {
        use AktorDeliveryOutcome::{NotAdmitted, OutcomeUnknown};
        let (outcome, cause, rejection) = match *self {
            Self::Input { cause, .. } => (NotAdmitted, cause, None),
            Self::DecodeReply { .. } => (OutcomeUnknown, Cause::Codec, None),
            Self::Call {
                outcome,
                cause,
                rejection,
                ..
            } => (outcome, cause, rejection),
        };
        crate::AktorDeliveryError::new(
            outcome,
            aktor::message::RemoteDeliveryCause::Remote { cause, rejection },
        )
    }
}

#[derive(Er)]
enum InputErr {
    AlreadyConsumed,
    Encode,
}

impl InputErr {
    fn cause(&self) -> Cause {
        match self {
            Self::AlreadyConsumed => Cause::Closed,
            Self::Encode => Cause::Codec,
        }
    }
}

impl<I: Send, O: 'static, C: Codec<I> + Codec<O>> Request<I, O, C> {
    fn encode_input(&mut self) -> ErResult<Vec<u8>, InputErr> {
        let input = self.input.take().er(InputErr::already_consumed)?;
        <C as Codec<I>>::encode(&input)
            .er_fix(pakke::PakError::into_parts)
            .er(InputErr::encode)
    }

    fn start(&mut self) -> Answer {
        let input = self.encode_input();
        let inner = self.inner.clone();
        let operation = self.operation;
        let options = self.options.subscribe();

        Box::pin(async move {
            let input = input.er_with(|error| RequestErr::input(operation.name, error.cause()))?;

            inner
                .send(operation.name, input, options)
                .await
                .er_with(|err| {
                    RequestErr::call(operation.name, err.outcome, err.cause, err.rejection)
                })
        })
    }
}

fn decode<O, C: Codec<O>>(
    operation: &'static str,
    bytes: Payload<'static>,
) -> ErResult<O, RequestErr> {
    C::decode(&bytes)
        .er_fix(pakke::PakError::into_parts)
        .er(|| RequestErr::decode_reply(operation))
}

impl<I: Send, O: 'static, C: Codec<I> + Codec<O>> Future for Request<I, O, C> {
    type Output = Result<O, (crate::AktorDeliveryError, String)>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let running = match &mut this.running {
            Some(running) => running,
            None => {
                let call = this.start();
                this.running.insert(call)
            }
        };

        running.as_mut().poll(cx).map(|result| {
            result
                .and_then(|bytes| decode::<O, C>(this.operation.name, bytes))
                .er_at(this.operation.caller)
                .er_split_with(|(err, report)| (err.delivery(), report))
        })
    }
}

impl<I, O, C> RetryRequest for Request<I, O, C> {
    type Options = AktorRetryOptions;

    fn retry(self, options: Self::Options) -> Self {
        self.retry(options)
    }
}
