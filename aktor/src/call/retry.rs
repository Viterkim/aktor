use super::*;

#[must_use = "await the call or make a latest session"]
pub struct Retried<T, I, R: RetryRequest, L> {
    call: AktorCall<T, I, R, L>,
    options: R::Options,
}
impl<T, I, R: RetryRequest, L> Retried<T, I, R, L> {
    pub(super) fn new(call: AktorCall<T, I, R, L>, options: R::Options) -> Self {
        Self { call, options }
    }

    pub fn latest<Sender, Results>(self) -> (Sender, Results)
    where
        L: Factory<T, I, Sender = Sender, Results = Results>,
        Sender: RetryRequest<Options = R::Options> + crate::latest::SendLatest<I>,
    {
        let call = self.call;
        let (sender, results) = call.factory.create(call.target, call.operation);
        let sender = sender.retry(self.options);

        crate::latest::SendLatest::send(&sender, call.input);
        (sender, results)
    }
}
impl<T, I, R: RetryRequest + Future, L> IntoFuture for Retried<T, I, R, L> {
    type Output = R::Output;
    type IntoFuture = R;

    fn into_future(self) -> R {
        self.call.into_request().retry(self.options)
    }
}
