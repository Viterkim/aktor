use super::*;
use aktor::call::{Request, RetryRequest, Start, Unsent};
use std::any::type_name;

impl<I, O, C> Unpin for AktorRemoteRequest<I, O, C> {}
impl<I, O, C> fmt::Debug for AktorRemoteRequest<I, O, C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AktorRemoteRequest")
            .field("operation", &self.operation.name)
            .finish_non_exhaustive()
    }
}
impl<I, O, C> AktorRemoteRequest<I, O, C> {
    pub(crate) fn new(inner: Arc<Inner>, operation: AktorOperation, input: I) -> Self {
        Self {
            inner,
            operation,
            input: Some(input),
            max_attempts: watch::channel(NonZeroUsize::MIN).0,
            running: None,
            codec: PhantomData,
        }
    }

    pub fn attempts(self, attempts: NonZeroUsize) -> Self {
        self.max_attempts.send_replace(attempts);
        self
    }
}

#[derive(Er)]
pub enum RequestErr {
    Input {
        operation: &'static str,
        cause: AktorRemoteCause,
    },
    DecodeReply {
        operation: &'static str,
        output: &'static str,
    },
    Call {
        operation: &'static str,
        #[er(fmt_skip)]
        delivery: AktorDeliveryError,
    },
}
impl RequestErr {
    fn delivery(self) -> AktorDeliveryError {
        use AktorDeliveryOutcome::{MayHaveRun, NeverRan};

        match self {
            Self::Input { cause, .. } => AktorDeliveryError::new(NeverRan, cause, None, None),
            Self::DecodeReply { .. } => {
                AktorDeliveryError::new(MayHaveRun, AktorRemoteCause::Codec, None, None)
            }
            Self::Call { delivery, .. } => delivery,
        }
    }
}

impl<I, O, C> Request for AktorRemoteRequest<I, O, C> {
    type Call<T, Input> = Unsent<T, Input, Self>;
    type Sent = Self;
    type Body = ();
}
impl<I: Send, O: 'static, C: Codec<I> + Codec<O>> Start for AktorRemoteRequest<I, O, C> {
    fn start(self) -> Self {
        self
    }
}
impl<I: Send, O: 'static, C: Codec<I> + Codec<O>> Future for AktorRemoteRequest<I, O, C> {
    type Output = Result<O, (AktorDeliveryError, String)>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let name = this.operation.name;
        let running = this.running.get_or_insert_with(|| {
            let input = this
                .input
                .take()
                .er(|| RequestErr::input(name, AktorRemoteCause::Closed))
                .and_then(|input| {
                    <C as Codec<I>>::encode(&input)
                        .er(|| RequestErr::input(name, AktorRemoteCause::Codec))
                });

            let inner = this.inner.clone();
            let max_attempts = this.max_attempts.subscribe();

            Box::pin(async move {
                inner.send(name, input?, max_attempts).await.er_with(|err| {
                    let delivery = AktorDeliveryError::new(
                        err.outcome,
                        err.cause,
                        err.refusal,
                        err.failure_id,
                    );
                    RequestErr::call(name, delivery)
                })
            })
        });

        running.as_mut().poll(cx).map(|result| {
            result
                .and_then(|bytes| {
                    <C as Codec<O>>::decode(&bytes)
                        .er(|| RequestErr::decode_reply(name, type_name::<O>()))
                })
                .er_at(this.operation.caller)
                .er_split_with(|(err, report)| (err.delivery(), report))
        })
    }
}

impl<I, O, C> RetryRequest for AktorRemoteRequest<I, O, C> {
    type Options = NonZeroUsize;

    fn attempts(self, options: Self::Options) -> Self {
        self.attempts(options)
    }
}
