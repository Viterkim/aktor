use super::*;

impl<T, I, R: Request, L> AktorCall<T, I, R, L> {
    #[doc(hidden)]
    #[inline(always)]
    pub fn new(call: Built<T, I, R>, factory: L) -> Self {
        Self {
            call: call.into(),
            factory,
        }
    }
}
// `into_future` isn't on `IntoFuture`, so std's one still works for a call on the state.
impl<T, I, R, L> AktorCall<T, I, R, L>
where
    R: Request<Call<T, I> = Unsent<T, I, R>>,
{
    /// The call without the handle it borrowed, so you can store it, spawn it or poll it yourself.
    pub fn into_future(self) -> R::Sent
    where
        R: Start,
    {
        self.call.built().request().start()
    }
}
impl<T, I, R: Request, L> AktorCall<T, I, R, L> {
    pub fn latest(self) -> (L::Sender, L::Results)
    where
        R: Start<Call<T, I> = Unsent<T, I, R>>,
        L: Factory<T, I, R::Body>,
    {
        let Parts {
            target,
            input,
            operation,
        } = self.call.built().parts;
        let (sender, results) = self.factory.create(target, operation);
        crate::latest::SendLatest::send(&sender, input);
        (sender, results)
    }

    /// Queue the call immediately, even past capacity. Calls run in push order however you await the replies.
    ///
    /// For input that changes every frame there's [`.latest()`](Self::latest).
    pub fn push<Reply>(self) -> Reply
    where
        R: Start<Call<T, I> = Unsent<T, I, R>, Sent: PushRequest<Reply = Reply>>,
    {
        self.into_future().push()
    }

    #[cfg(aktor_remote)]
    pub fn attempts(self, options: R::Options) -> Retried<T, I, R, L>
    where
        R: RetryRequest + Request<Call<T, I> = Unsent<T, I, R>>,
    {
        Retried::new(self.call.built(), self.factory, options)
    }
}
impl<T, I, R, L> Future for AktorCall<T, I, R, L>
where
    R: Request<Call<T, I>: Future>,
{
    type Output = <R::Call<T, I> as Future>::Output;

    #[inline(always)]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.project().call.poll(cx)
    }
}

shows! {
    [T, I, R: Request, L] AktorCall<T, I, R, L>;
}
