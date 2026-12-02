use super::*;
use crate::message::consumed;
use core::{
    future::poll_fn,
    ops::AsyncFnOnce,
    pin::Pin,
    task::{Context, ready},
};

pub(super) trait Prepared<S, O>: Job<S> {
    fn set_answer(&mut self, answer: Rc<Answer<O>>);
}
impl<S, F, I, O> Prepared<S, O> for Call<F, I, O>
where
    F: for<'s> AsyncFnOnce(&'s mut S, I) -> O,
{
    fn set_answer(&mut self, answer: Rc<Answer<O>>) {
        self.answer = Some(answer);
    }
}

impl<'a, S: 'static, O: 'static, Role, Clock, End> Request<'a, S, O, Role, Clock, End> {
    pub fn new<F, I, Member>(
        handle: &'a Handle<S, Role, Clock, End, Member>,
        operation: Operation,
        function: F,
        input: I,
    ) -> Self
    where
        F: for<'s> AsyncFnOnce(&'s mut S, I) -> O + 'static,
        I: 'static,
    {
        Self {
            inner: &handle.inner,
            role: PhantomData,
            operation,
            call: Some(Box::new(Call {
                function: Some((function, input)),
                answer: None,
            })),
            reply: None,
            space: None,
            submitted: false,
        }
    }

    #[cfg(any(
        feature = "tokio",
        all(feature = "std_thread", not(target_family = "wasm")),
        feature = "embassy",
        feature = "browser_local"
    ))]
    pub fn timeout(self, duration: core::time::Duration) -> crate::AktorTimeout<Self>
    where
        Clock: clock::AktorClock,
    {
        Clock::timeout(self, duration)
    }

    pub fn send(self) -> RequestSend<'a, S, O, Role, Clock, End> {
        RequestSend(Some(self))
    }

    fn prepare_reply(&mut self) {
        if self.reply.is_some() {
            return;
        }

        let call = self.call.as_mut().unwrap_or_else(|| consumed());
        let answer = Rc::new(Answer {
            completion: self.inner.completion.clone(),
            result: RefCell::new(AnswerState::Waiting(None)),
        });
        call.set_answer(answer.clone());
        self.reply = Some(Reply {
            clock: PhantomData,
            answer,
            taken: false,
        });
    }

    fn refused(&self) -> (crate::delivery::AktorDeliveryError, String) {
        crate::Delivery::reported(self.inner.completion.refused.get())
    }

    fn poll_admit(&mut self, context: &mut Context<'_>) -> Poll<bool> {
        if self.reply.as_ref().is_some_and(|reply| reply.taken) {
            consumed();
        }

        if self.submitted {
            return Poll::Ready(true);
        }

        if self.space.is_none() {
            let admitted = self.try_admit();
            if admitted.is_ready() {
                return admitted;
            }
        }

        self.space
            .get_or_insert_with(|| self.inner.space.listen())
            .register(context);
        self.try_admit()
    }

    fn try_admit(&mut self) -> Poll<bool> {
        if !self.inner.open.get() {
            self.space = None;
            return Poll::Ready(false);
        }

        if self.inner.enqueue(|| Message {
            operation: self.operation,
            job: self.call.take().unwrap_or_else(|| consumed()),
        }) {
            self.submitted = true;
            self.space = None;
            Poll::Ready(true)
        } else {
            Poll::Pending
        }
    }
}
impl<S: 'static, O: 'static, Role, Clock, End> Future for Request<'_, S, O, Role, Clock, End> {
    type Output = Result<O, (crate::delivery::AktorDeliveryError, alloc::string::String)>;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();

        this.prepare_reply();
        if !ready!(this.poll_admit(context)) {
            return Poll::Ready(Err(this.refused()));
        }
        let output = Pin::new(this.reply.as_mut().unwrap_or_else(|| consumed())).poll(context);

        if output.is_ready() {
            this.submitted = false;
        }

        output
    }
}
impl<'a, S: 'static, Role, Clock, End> Request<'a, S, (), Role, Clock, End> {
    pub(crate) async fn run_interval(mut self) -> bool {
        self.prepare_reply();
        poll_fn(|cx| self.poll_admit(cx)).await
            && self.reply.unwrap_or_else(|| consumed()).await.is_ok()
    }

    pub fn cast(self) -> RequestCast<'a, S, Role, Clock, End> {
        RequestCast(Some(self))
    }
}

#[must_use = "futures do nothing unless you `.await` or poll them"]
pub struct RequestSend<'a, S, O, Role = (), Clock = (), End = core::convert::Infallible>(
    Option<Request<'a, S, O, Role, Clock, End>>,
);
impl<S, O, Role, Clock, End> Unpin for RequestSend<'_, S, O, Role, Clock, End> {}
impl<S: 'static, O: 'static, Role, Clock, End> Future for RequestSend<'_, S, O, Role, Clock, End> {
    type Output =
        Result<Reply<O, Clock>, (crate::delivery::AktorDeliveryError, alloc::string::String)>;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let Some(request) = &mut this.0 else {
            consumed();
        };

        request.prepare_reply();
        let admitted = ready!(request.poll_admit(context));
        let Some(request) = this.0.take() else {
            consumed();
        };

        if admitted {
            Poll::Ready(Ok(request.reply.unwrap_or_else(|| consumed())))
        } else {
            Poll::Ready(Err(request.refused()))
        }
    }
}

#[must_use = "futures do nothing unless you `.await` or poll them"]
pub struct RequestCast<'a, S, Role = (), Clock = (), End = core::convert::Infallible>(
    Option<Request<'a, S, (), Role, Clock, End>>,
);
impl<S, Role, Clock, End> Unpin for RequestCast<'_, S, Role, Clock, End> {}
impl<S: 'static, Role, Clock, End> Future for RequestCast<'_, S, Role, Clock, End> {
    type Output = Result<(), (crate::delivery::AktorDeliveryError, alloc::string::String)>;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        let request = &mut self.get_mut().0;
        let pending = request.as_mut().unwrap_or_else(|| consumed());
        let admitted = ready!(pending.poll_admit(context));
        let result = if admitted {
            Ok(())
        } else {
            Err(pending.refused())
        };
        request.take();
        Poll::Ready(result)
    }
}

impl<O> Answer<O> {
    fn try_take(&self) -> Option<Result<O, Option<crate::Delivery>>> {
        let mut result = self.result.borrow_mut();

        match *result {
            AnswerState::Waiting(_) => return None,
            AnswerState::Ready(_) | AnswerState::Abandoned | AnswerState::Consumed => {}
        }

        let previous = core::mem::replace(&mut *result, AnswerState::Consumed);

        drop(result);

        match previous {
            AnswerState::Ready(output) => Some(output),
            AnswerState::Waiting(_) | AnswerState::Abandoned | AnswerState::Consumed => consumed(),
        }
    }

    fn finish(&self, output: Result<O, Option<crate::Delivery>>) {
        let previous = {
            let mut result = self.result.borrow_mut();

            match *result {
                AnswerState::Waiting(_) => {}
                AnswerState::Ready(_) | AnswerState::Abandoned | AnswerState::Consumed => {
                    drop(result);
                    drop(output);
                    return;
                }
            }

            core::mem::replace(&mut *result, AnswerState::Ready(output))
        };

        if let AnswerState::Waiting(Some(waker)) = previous {
            crate::local::wake(waker);
        }
    }

    fn poll(&self, context: &mut Context<'_>) -> Poll<Result<O, Option<crate::Delivery>>> {
        if let Some(output) = self.try_take() {
            return Poll::Ready(output);
        }

        let replacement = context.waker().clone();
        let mut result = self.result.borrow_mut();

        if let AnswerState::Waiting(waiter) = &mut *result {
            let old = waiter.replace(replacement);
            drop(result);
            drop(old);
            return Poll::Pending;
        }

        // Cloning the waker can run code that completes the call.
        drop(result);
        self.try_take().map_or_else(|| consumed(), Poll::Ready)
    }
}

impl<S, F, I, O> Job<S> for Call<F, I, O>
where
    F: for<'s> AsyncFnOnce(&'s mut S, I) -> O,
{
    fn run<'s>(
        &'s mut self,
        state: &'s mut S,
        hooks: &'s mut hooks::CallHooks<S>,
        operation: Operation,
    ) -> LocalFuture<'s, ()> {
        Box::pin(async move {
            if let Some((function, input)) = self.function.take() {
                let (function, input) = hooks.before_call(state, operation, function, input);

                let output = function(state, input).await;

                let output = hooks.after_call(state, operation, output);
                if let Some(answer) = self.answer.take() {
                    answer.finish(Ok(output));
                }
            }
        })
    }
}
impl<F, I, O> Drop for Call<F, I, O> {
    fn drop(&mut self) {
        if let Some(answer) = self.answer.take() {
            answer.finish(Err(answer.completion.lost.get().cloned()));
        }
    }
}

impl<O, Clock> Reply<O, Clock> {
    pub fn try_take(
        &mut self,
    ) -> Option<Result<O, (crate::delivery::AktorDeliveryError, alloc::string::String)>> {
        if self.taken {
            return None;
        }
        let output = self.answer.try_take()?;
        self.taken = true;
        Some(match output {
            Ok(value) => Ok(value),
            Err(outcome) => Err(crate::Delivery::reported(outcome.as_ref())),
        })
    }

    #[cfg(any(
        feature = "tokio",
        all(feature = "std_thread", not(target_family = "wasm")),
        feature = "embassy",
        feature = "browser_local"
    ))]
    pub fn timeout(&mut self, duration: core::time::Duration) -> crate::AktorTimeout<&mut Self>
    where
        Clock: clock::AktorClock,
    {
        Clock::timeout(self, duration)
    }
}
impl<O, Clock> Future for Reply<O, Clock> {
    type Output = Result<O, (crate::delivery::AktorDeliveryError, alloc::string::String)>;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();

        if this.taken {
            consumed();
        }
        let result = ready!(this.answer.poll(context));
        this.taken = true;
        Poll::Ready(match result {
            Ok(value) => Ok(value),
            Err(outcome) => Err(crate::Delivery::reported(outcome.as_ref())),
        })
    }
}
impl<O, Clock> Drop for Reply<O, Clock> {
    fn drop(&mut self) {
        let previous = self.answer.result.replace(AnswerState::Abandoned);
        drop(previous);
    }
}
