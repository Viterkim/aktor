use super::*;
use aktor::call::{CastRequest, RetryRequest, SendRequest};
use std::future::poll_fn;
use tokio::task::JoinError;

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

impl<I, O, C> Request<I, O, C> {
    pub(crate) fn new(inner: Arc<Inner>, operation: Operation, input: I) -> Self {
        let timeout = inner.options.timeout;

        Self {
            inner,
            operation,
            input: Some(Box::new(input)),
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
    DecodeReply,
    ReplyLost,
    Call {
        outcome: AktorDeliveryOutcome,
        cause: Cause,
        rejection: Option<crate::Rejection>,
        failure_id: Option<aktor::FailureId>,
    },
    Cast {
        outcome: AktorDeliveryOutcome,
        cause: Cause,
        rejection: Option<crate::Rejection>,
        failure_id: Option<aktor::FailureId>,
    },
}
impl RequestErr {
    fn delivery(&self) -> crate::AktorDeliveryError {
        use AktorDeliveryOutcome::{NotAdmitted, OutcomeUnknown};
        let (outcome, cause, rejection) = match *self {
            Self::Input { cause, .. } => (NotAdmitted, cause, None),
            Self::DecodeReply => (OutcomeUnknown, Cause::Codec, None),
            Self::ReplyLost => (OutcomeUnknown, Cause::Closed, None),
            Self::Call {
                outcome,
                cause,
                rejection,
                ..
            }
            | Self::Cast {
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
            .map_err(aktor::data::DataError::into_parts)
            .er(InputErr::encode)
    }

    fn start(&mut self, cast: bool) -> Execution {
        if let Some(running) = self.running.take() {
            return running;
        }

        let (admitted, received) = oneshot::channel();
        let detach = Arc::new(tokio::sync::Notify::new());
        let call = (!cast).then(|| crate::client::Call {
            admitted: Some(admitted),
            detach: detach.clone(),
        });

        let input = self.encode_input();
        let inner = self.inner.clone();
        let operation = self.operation;
        let options = self.options.subscribe();

        let receipt = crate::receipt::Receipt::default();
        let pending = receipt.pending.clone();
        let answer: Answer = Box::pin(async move {
            let input = input.er_with(|error| RequestErr::input(operation.name, error.cause()))?;

            inner
                .send(operation.name, input, options, call, &pending)
                .await
                .er_with(|err| {
                    if cast {
                        RequestErr::cast(err.outcome, err.cause, err.rejection, err.failure_id)
                    } else {
                        RequestErr::call(err.outcome, err.cause, err.rejection, err.failure_id)
                    }
                })
        });

        Execution {
            answer,
            admitted: received,
            detach,
            receipt,
        }
    }

    pub async fn send(mut self) -> Result<Reply<O>, (crate::AktorDeliveryError, String)>
    where
        O: Send,
    {
        finish_send(self.start(false), decode::<O, C>).await
    }
}

fn decode<O, C: Codec<O>>(bytes: Payload<'static>) -> ErResult<O, RequestErr> {
    C::decode(&bytes)
        .map_err(aktor::data::DataError::into_parts)
        .er(RequestErr::decode_reply)
}

fn public<O>(result: ErResult<O, RequestErr>) -> Result<O, (crate::AktorDeliveryError, String)> {
    result.er_with(RequestErr::delivery).er_split()
}

async fn finish_send<O: Send + 'static>(
    Execution {
        mut answer,
        admitted: mut received,
        mut receipt,
        ..
    }: Execution,
    decode: fn(Payload<'static>) -> ErResult<O, RequestErr>,
) -> Result<Reply<O>, (crate::AktorDeliveryError, String)> {
    let result = tokio::select! {
        biased;
        admission = &mut received => {
            if admission.is_ok() {
                return Ok(Reply::start(async move { answer.await.and_then(decode) }, receipt));
            }
            answer.await
        }
        result = &mut answer => {
            // One read can deliver both admission and a failed reply.
            if received.try_recv().is_ok() {
                return Ok(Reply::start(async move { result.and_then(decode) }, receipt));
            }
            result
        }
    };

    let mut result = Some(public(result.and_then(decode)));
    let output = poll_fn(|cx| receipt.poll(cx, |_| Poll::Ready(result.take().unwrap()))).await?;
    Ok(Reply::start(async move { Ok(output) }, receipt))
}

impl<I: Send, O: 'static, C: Codec<I> + Codec<O>> Future for Request<I, O, C> {
    type Output = Result<O, (crate::AktorDeliveryError, String)>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let running = match &mut this.running {
            Some(running) => running,
            None => {
                let call = this.start(false);
                this.running.insert(call)
            }
        };

        running.receipt.poll(cx, |cx| {
            running
                .answer
                .as_mut()
                .poll(cx)
                .map(|result| public(result.and_then(decode::<O, C>)))
        })
    }
}
impl<O: Send + 'static> Reply<O> {
    fn start(
        answer: impl Future<Output = ErResult<O, RequestErr>> + Send + 'static,
        receipt: crate::receipt::Receipt,
    ) -> Self {
        Self {
            receipt,
            answer: Some(tokio::spawn(answer)),
        }
    }
}
impl<O> Future for Reply<O> {
    type Output = Result<O, (crate::AktorDeliveryError, String)>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.as_mut().get_mut();
        this.receipt.poll(cx, |cx| {
            Pin::new(this.answer.as_mut().expect("reply already received"))
                .poll(cx)
                .map(finish)
        })
    }
}

/// A reply task that died says nothing about whether the call ran.
fn finish<O>(
    joined: Result<ErResult<O, RequestErr>, JoinError>,
) -> Result<O, (crate::AktorDeliveryError, String)> {
    public(joined.er(RequestErr::reply_lost).and_then(|output| output))
}
impl<O> Drop for Reply<O> {
    fn drop(&mut self) {
        if let Some(answer) = &self.answer {
            answer.abort();
        }
    }
}

impl<I, O, C> RetryRequest for Request<I, O, C> {
    type Options = AktorRetryOptions;

    fn retry(self, options: Self::Options) -> Self {
        self.retry(options)
    }
}
impl<I: Send + 'static, O: Send + 'static, C: Codec<I> + Codec<O> + 'static> SendRequest
    for Request<I, O, C>
{
    type Send =
        Pin<Box<dyn Future<Output = Result<Reply<O>, (crate::AktorDeliveryError, String)>> + Send>>;

    fn send(mut self) -> Self::Send {
        Box::pin(async move { finish_send(self.start(false), decode::<O, C>).await })
    }
}
impl<I: Send + 'static, C: Codec<I> + Codec<()> + 'static> CastRequest for Request<I, (), C> {
    type Output = Result<(), (crate::AktorDeliveryError, String)>;
    type Cast = Pin<Box<dyn Future<Output = Self::Output> + Send>>;

    fn cast(mut self) -> Self::Cast {
        Box::pin(async move {
            let mut running = self.start(true);
            running.detach.notify_one();

            poll_fn(|cx| {
                running.receipt.poll(cx, |cx| {
                    running
                        .answer
                        .as_mut()
                        .poll(cx)
                        .map(|result| public(result.map(|_| ())))
                })
            })
            .await
        })
    }
}
