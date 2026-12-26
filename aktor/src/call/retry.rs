use super::*;
use crate::latest::{Factory, SendLatest};
use core::future::IntoFuture;

#[must_use = "await the call or make a latest session"]
pub struct Retried<T, I, R: RetryRequest, L> {
    call: Built<T, I, R>,
    factory: L,
    options: R::Options,
}
impl<T, I, R: RetryRequest, L> Retried<T, I, R, L> {
    pub(super) fn new(call: Built<T, I, R>, factory: L, options: R::Options) -> Self {
        Self {
            call,
            factory,
            options,
        }
    }

    pub fn latest<Sender, Results>(self) -> (Sender, Results)
    where
        L: Factory<T, I, (), Sender = Sender, Results = Results>,
        Sender: RetryRequest<Options = R::Options> + SendLatest<I>,
    {
        let Parts {
            target,
            input,
            operation,
        } = self.call.parts;
        let (sender, results) = self.factory.create(target, operation);
        let sender = sender.attempts(self.options);

        sender.send(input);
        (sender, results)
    }
}
impl<T, I, R: RetryRequest + Future, L> IntoFuture for Retried<T, I, R, L> {
    type Output = R::Output;
    type IntoFuture = R;

    fn into_future(self) -> R {
        self.call.request().attempts(self.options)
    }
}

shows! {
    [T, I, R: RetryRequest, L] Retried<T, I, R, L>;
}
