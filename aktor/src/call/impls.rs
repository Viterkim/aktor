use super::*;

impl<T, I, R, L> AktorCall<T, I, R, L> {
    #[doc(hidden)]
    pub fn new(
        target: T,
        input: I,
        operation: AktorOperation,
        request: fn(T, I, AktorOperation) -> R,
        factory: L,
    ) -> Self {
        Self {
            target,
            input,
            request,
            factory,
            operation,
        }
    }

    // With Sender and Results as generics you get Factory's error message if you forgot #[aktor(latest)].
    pub fn latest<Sender, Results>(self) -> (Sender, Results)
    where
        L: Factory<T, I, Sender = Sender, Results = Results>,
        Sender: crate::latest::SendLatest<I>,
    {
        let (sender, results) = self.factory.create(self.target, self.operation);
        crate::latest::SendLatest::send(&sender, self.input);
        (sender, results)
    }

    pub(super) fn into_request(self) -> R {
        (self.request)(self.target, self.input, self.operation)
    }

    /// Queue the call immediately, even past capacity. Calls run in push order however you await the replies.
    /// For input that changes every frame you can use [`.latest()`](Self::latest).
    pub fn push<Reply>(self) -> Reply
    where
        R: IntoFuture,
        R::IntoFuture: PushRequest<Reply = Reply>,
    {
        self.into_future().push()
    }

    /// Wait for queue admission and keep the reply for later.
    pub fn send(self) -> R::Send
    where
        R: SendRequest,
    {
        self.into_request().send()
    }

    pub fn cast<Cast>(self) -> Cast
    where
        R: CastRequest<Cast = Cast>,
    {
        self.into_request().cast()
    }

    pub fn timeout(self, duration: core::time::Duration) -> R::Timed
    where
        R: TimeoutRequest,
    {
        self.into_request().timeout(duration)
    }

    #[cfg(feature = "remote")]
    pub fn retry(self, options: R::Options) -> Retried<T, I, R, L>
    where
        R: RetryRequest,
    {
        Retried::new(self, options)
    }
}
impl<T, I, R: IntoFuture, L> IntoFuture for AktorCall<T, I, R, L> {
    type Output = R::Output;
    type IntoFuture = R::IntoFuture;

    fn into_future(self) -> Self::IntoFuture {
        self.into_request().into_future()
    }
}
