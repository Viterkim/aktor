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

impl<'a, S: 'static, O: 'static, Role, Clock> Request<'a, S, O, Role, Clock> {
    pub fn new<F, I, Member>(
        handle: &'a Handle<S, Role, Clock, Member>,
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
            dead: Default::default(),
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

    pub fn send(self) -> RequestSend<'a, S, O, Role, Clock> {
        RequestSend(Some(self))
    }

    fn prepare_reply(&mut self) {
        if self.reply.is_some() {
            return;
        }

        let call = self.call.as_mut().unwrap_or_else(|| consumed());
        let answer = Rc::new(Answer {
            completion: self.inner.jobs.completion.clone(),
            result: RefCell::new(AnswerState::Waiting(None)),
        });
        call.set_answer(answer.clone());
        self.reply = Some(Reply {
            clock: PhantomData,
            answer,
            dead: Default::default(),
        });
    }

    fn poll_admit(&mut self, context: &mut Context<'_>) -> Poll<bool> {
        if self
            .reply
            .as_ref()
            .is_some_and(|reply| reply.answer.is_taken())
        {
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
        if !self.inner.jobs.is_open() {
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
impl<S: 'static, O: 'static, Role, Clock> Future for Request<'_, S, O, Role, Clock> {
    type Output = O;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<O> {
        let this = self.get_mut();

        this.prepare_reply();
        if !ready!(this.poll_admit(context)) {
            return this.inner.jobs.completion.lost(&mut this.dead, context);
        }
        let output = Pin::new(this.reply.as_mut().unwrap_or_else(|| consumed())).poll(context);

        if output.is_ready() {
            this.submitted = false;
        }

        output
    }
}
impl<'a, S: 'static, Role, Clock> Request<'a, S, (), Role, Clock> {
    pub(crate) async fn run_interval(mut self) -> bool {
        self.prepare_reply();
        if !poll_fn(|cx| self.poll_admit(cx)).await {
            return false;
        }

        let reply = self.reply.take().unwrap_or_else(|| consumed());
        poll_fn(|cx| reply.answer.poll(cx)).await.is_some()
    }

    pub fn cast(self) -> RequestCast<'a, S, Role, Clock> {
        RequestCast(Some(self))
    }
}

#[must_use = "futures do nothing unless you `.await` or poll them"]
pub struct RequestSend<'a, S, O, Role = (), Clock = ()>(Option<Request<'a, S, O, Role, Clock>>);
impl<S, O, Role, Clock> Unpin for RequestSend<'_, S, O, Role, Clock> {}
impl<S: 'static, O: 'static, Role, Clock> Future for RequestSend<'_, S, O, Role, Clock> {
    type Output = Reply<O, Clock>;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Reply<O, Clock>> {
        let this = self.get_mut();
        let Some(request) = &mut this.0 else {
            consumed();
        };

        request.prepare_reply();
        if !ready!(request.poll_admit(context)) {
            return request
                .inner
                .jobs
                .completion
                .lost(&mut request.dead, context);
        }

        let Some(request) = this.0.take() else {
            consumed();
        };
        Poll::Ready(request.reply.unwrap_or_else(|| consumed()))
    }
}

#[must_use = "futures do nothing unless you `.await` or poll them"]
pub struct RequestCast<'a, S, Role = (), Clock = ()>(Option<Request<'a, S, (), Role, Clock>>);
impl<S, Role, Clock> Unpin for RequestCast<'_, S, Role, Clock> {}
impl<S: 'static, Role, Clock> Future for RequestCast<'_, S, Role, Clock> {
    type Output = ();

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<()> {
        let request = &mut self.get_mut().0;
        let pending = request.as_mut().unwrap_or_else(|| consumed());
        if !ready!(pending.poll_admit(context)) {
            return pending
                .inner
                .jobs
                .completion
                .lost(&mut pending.dead, context);
        }

        request.take();
        Poll::Ready(())
    }
}

impl<O> Answer<O> {
    fn try_take(&self) -> Option<O> {
        let mut result = self.result.borrow_mut();

        if !matches!(*result, AnswerState::Ready(_)) {
            return None;
        }

        match core::mem::replace(&mut *result, AnswerState::Taken) {
            AnswerState::Ready(output) => Some(output),
            AnswerState::Waiting(_)
            | AnswerState::Lost
            | AnswerState::Taken
            | AnswerState::Abandoned => consumed(),
        }
    }

    fn is_taken(&self) -> bool {
        matches!(*self.result.borrow(), AnswerState::Taken)
    }

    /// The call's answer, or `Lost` when it was dropped without one.
    fn settle(&self, settled: AnswerState<O>) {
        let previous = {
            let mut result = self.result.borrow_mut();

            match *result {
                AnswerState::Waiting(_) => {}
                AnswerState::Ready(_)
                | AnswerState::Lost
                | AnswerState::Taken
                | AnswerState::Abandoned => {
                    drop(result);
                    drop(settled);
                    return;
                }
            }

            core::mem::replace(&mut *result, settled)
        };

        if let AnswerState::Waiting(Some(waker)) = previous {
            crate::local::wake(waker);
        }
    }

    /// `None` once the call is lost, it stays lost.
    fn poll(&self, context: &mut Context<'_>) -> Poll<Option<O>> {
        if let Some(output) = self.try_take() {
            return Poll::Ready(Some(output));
        }

        let replacement = context.waker().clone();
        let mut result = self.result.borrow_mut();

        match &mut *result {
            AnswerState::Waiting(waiter) => {
                let old = waiter.replace(replacement);
                drop(result);
                drop(old);
                Poll::Pending
            }
            AnswerState::Lost => Poll::Ready(None),
            // Cloning the waker can run code that completes the call.
            AnswerState::Ready(_) => {
                drop(result);
                Poll::Ready(self.try_take())
            }
            AnswerState::Taken | AnswerState::Abandoned => consumed(),
        }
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
                    answer.settle(AnswerState::Ready(output));
                }
            }
        })
    }
}
impl<F, I, O> Drop for Call<F, I, O> {
    fn drop(&mut self) {
        if let Some(answer) = self.answer.take() {
            answer.settle(AnswerState::Lost);
        }
    }
}

impl<O, Clock> Reply<O, Clock> {
    /// The answer if it's already here. A lost one never comes, like a native reply.
    pub fn try_take(&mut self) -> Option<O> {
        self.answer.try_take()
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
    type Output = O;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<O> {
        let this = self.get_mut();

        match this.answer.poll(context) {
            Poll::Ready(Some(value)) => Poll::Ready(value),
            Poll::Ready(None) => this.answer.completion.lost(&mut this.dead, context),
            #[cfg(aktor_shared_group)]
            Poll::Pending => this.answer.completion.waiting(&mut this.dead, context),
            #[cfg(not(aktor_shared_group))]
            Poll::Pending => Poll::Pending,
        }
    }
}
impl<O, Clock> Drop for Reply<O, Clock> {
    fn drop(&mut self) {
        let previous = self.answer.result.replace(AnswerState::Abandoned);
        drop(previous);
    }
}
