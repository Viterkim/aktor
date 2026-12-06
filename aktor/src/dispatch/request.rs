use super::*;
use crate::{
    AktorTimeout,
    call::{SendRequest, TimeoutRequest},
    message::RequestSend,
};
use alloc::boxed::Box;
use core::{
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};

trait Prepared<S, I, O, Role> {
    fn request(self: Box<Self>, handle: &Handle<S, Role>, operation: Operation) -> Request<S, O>
    where
        O: Send;
}

impl<S: 'static, I: Send + 'static, O: 'static, Role, F> Prepared<S, I, O, Role> for (F, I)
where
    F: for<'s> AsyncFnOnce(&'s mut S, I) -> O + Send + 'static,
{
    fn request(self: Box<Self>, handle: &Handle<S, Role>, operation: Operation) -> Request<S, O>
    where
        O: Send,
    {
        let (function, input) = *self;
        call_async(handle, operation, function, input)
    }
}

/// Dedicated actor request before its input enters the mailbox.
#[doc(hidden)]
pub struct Queued<'a, S, I, O, Role = ()> {
    handle: &'a Handle<S, Role>,
    pending: Option<Box<dyn Prepared<S, I, O, Role> + Send>>,
    operation: Operation,
    running: Option<Request<S, O>>,
}
impl<'a, S: 'static, I: Send + 'static, O: 'static, Role> Queued<'a, S, I, O, Role> {
    pub(crate) fn read<F>(
        handle: &'a Handle<S, Role>,
        operation: Operation,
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
        operation: Operation,
        function: F,
        input: I,
    ) -> Self
    where
        F: for<'s> AsyncFnOnce(&'s mut S, I) -> O + Send + 'static,
    {
        Self {
            handle,
            pending: Some(Box::new((function, input))),
            operation,
            running: None,
        }
    }
}
impl<'a, S: 'static, I: Send + 'static, O: Send + 'static, Role> Queued<'a, S, I, O, Role> {
    fn take_request(&mut self) -> Request<S, O> {
        if let Some(request) = self.running.take() {
            return request;
        }

        self.pending
            .take()
            .unwrap_or_else(|| crate::message::consumed())
            .request(self.handle, self.operation)
    }
}

impl<'a, S: 'static, I: Send + 'static, O: Send + 'static, Role> SendRequest
    for Queued<'a, S, I, O, Role>
{
    type Send = RequestSend<S, O>;

    fn send(mut self) -> Self::Send {
        self.take_request().send()
    }
}
impl<'a, S: 'static, I: Send + 'static, O: Send + 'static, Role> TimeoutRequest
    for Queued<'a, S, I, O, Role>
{
    type Timed = AktorTimeout<Request<S, O>>;

    fn timeout(mut self, duration: Duration) -> Self::Timed {
        self.take_request().timeout(duration)
    }
}

impl<S: 'static, I: Send + 'static, O: Send + 'static, Role> Future for Queued<'_, S, I, O, Role> {
    type Output = O;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();

        if this.running.is_none() {
            this.running = Some(this.take_request());
        }

        match &mut this.running {
            Some(request) => Pin::new(request).poll(cx),
            None => crate::message::consumed(),
        }
    }
}
