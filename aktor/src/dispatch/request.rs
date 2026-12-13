use super::*;
use crate::{
    AktorTimeout,
    call::{SendRequest, TimeoutRequest},
    message::RequestSend,
};
use alloc::boxed::Box;
use core::time::Duration;

trait Prepared<S, I, O, Role> {
    fn request(
        self: Box<Self>,
        handle: &Handle<S, Role>,
        operation: AktorOperation,
    ) -> AktorRequest<S, O>
    where
        O: Send;
}

impl<S: 'static, I: Send + 'static, O: 'static, Role, F> Prepared<S, I, O, Role> for (F, I)
where
    F: for<'s> AsyncFnOnce(&'s mut S, I) -> O + Send + 'static,
{
    fn request(
        self: Box<Self>,
        handle: &Handle<S, Role>,
        operation: AktorOperation,
    ) -> AktorRequest<S, O>
    where
        O: Send,
    {
        let (function, input) = *self;
        call_async(handle, operation, function, input)
    }
}

#[doc(hidden)]
pub struct Queued<'a, S, I, O, Role = ()> {
    handle: &'a Handle<S, Role>,
    pending: Box<dyn Prepared<S, I, O, Role> + Send>,
    operation: AktorOperation,
}
impl<'a, S: 'static, I: Send + 'static, O: 'static, Role> Queued<'a, S, I, O, Role> {
    pub(crate) fn read<F>(
        handle: &'a Handle<S, Role>,
        operation: AktorOperation,
        function: F,
        input: I,
    ) -> Self
    where
        F: for<'s> AsyncFnOnce(&'s S, I) -> O + Send + 'static,
    {
        Self::write(
            handle,
            operation,
            async move |state: &mut S, input| function(state, input).await,
            input,
        )
    }

    pub(crate) fn write<F>(
        handle: &'a Handle<S, Role>,
        operation: AktorOperation,
        function: F,
        input: I,
    ) -> Self
    where
        F: for<'s> AsyncFnOnce(&'s mut S, I) -> O + Send + 'static,
    {
        Self {
            handle,
            pending: Box::new((function, input)),
            operation,
        }
    }
}
impl<S: 'static, I: Send + 'static, O: Send + 'static, Role> IntoFuture
    for Queued<'_, S, I, O, Role>
{
    type Output = O;
    type IntoFuture = AktorRequest<S, O>;

    fn into_future(self) -> Self::IntoFuture {
        self.pending.request(self.handle, self.operation)
    }
}
impl<S: 'static, I: Send + 'static, O: Send + 'static, Role> SendRequest
    for Queued<'_, S, I, O, Role>
{
    type Send = RequestSend<S, O>;

    fn send(self) -> Self::Send {
        self.into_future().send()
    }
}
impl<S: 'static, I: Send + 'static, O: Send + 'static, Role> TimeoutRequest
    for Queued<'_, S, I, O, Role>
{
    type Timed = AktorTimeout<AktorRequest<S, O>>;

    fn timeout(self, duration: Duration) -> Self::Timed {
        self.into_future().timeout(duration)
    }
}
