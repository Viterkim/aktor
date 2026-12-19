use super::*;
use crate::{message::consumed, request::PushRequest};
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

impl<'a, S: 'static, O: 'static, Role, Clock> AktorLocalRequest<'a, S, O, Role, Clock> {
    pub fn new<F, I, Member>(
        handle: &'a AktorLocal<S, Role, Clock, Member>,
        operation: AktorOperation,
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

    pub fn push(mut self) -> AktorLocalReply<O, Clock> {
        if self.reply.is_some() {
            consumed();
        }

        self.prepare_reply();
        let reply = self.reply.take().unwrap_or_else(|| consumed());

        if self.inner.jobs.is_open() {
            let piled_up = self.inner.queue.borrow_mut().push(Message {
                operation: self.operation,
                job: self.call.take().unwrap_or_else(|| consumed()),
            });

            if let Some(waiting) = piled_up
                && let Some(stuck) = self.inner.pushed(waiting)
            {
                let failure = er_new!(crate::AktorPhase::Runner, stuck);
                let delivery = self.inner.jobs.completion.record_cause(failure);
                self.inner.lost(Some(delivery.0));
                self.inner.close();
            } else {
                self.inner.wake_owner();
            }
        } else {
            #[cfg(all(feature = "std", not(aktor_host_producer)))]
            self.late_call();
            reply.answer.settle(AnswerState::Lost);
        }

        reply
    }

    #[cfg(all(feature = "std", not(aktor_host_producer)))]
    fn late_call(&self) {
        let Some((name, _, group)) = self.inner.jobs.completion.group.borrow().clone() else {
            return;
        };

        match group {
            StopSignal::Local(kill) => kill.late_call(&name, self.operation),
            #[cfg(any(
                all(any(feature = "tokio", feature = "bevy"), not(target_family = "wasm")),
                aktor_browser_local
            ))]
            StopSignal::Native(kill) => kill.late_call(&name, self.operation),
        }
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
        self.reply = Some(AktorLocalReply {
            clock: PhantomData,
            answer,
            dead: Default::default(),
        });
    }

    fn poll_admit(&mut self, context: &mut Context<'_>, interval: bool) -> Poll<bool> {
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
            let admitted = self.try_admit(interval);
            if admitted.is_ready() {
                return admitted;
            }
        }

        self.space
            .get_or_insert_with(|| self.inner.space.listen())
            .register(context);
        self.try_admit(interval)
    }

    fn try_admit(&mut self, interval: bool) -> Poll<bool> {
        if !self.inner.jobs.is_open() {
            #[cfg(all(feature = "std", not(aktor_host_producer)))]
            if !interval && self.space.is_none() && self.call.is_some() {
                self.late_call();
            }

            self.space = None;
            self.call.take();
            return Poll::Ready(false);
        }

        let admitted = self.inner.queue.borrow_mut().admit(interval, || Message {
            operation: self.operation,
            job: self.call.take().unwrap_or_else(|| consumed()),
        });

        if admitted {
            self.submitted = true;
            self.inner.wake_owner();
            self.space = None;
            Poll::Ready(true)
        } else {
            Poll::Pending
        }
    }
}
impl<S> Inner<S> {
    fn pushed(&self, waiting: usize) -> Option<crate::report::Stuck> {
        let group = self.jobs.completion.group.borrow();
        let (_, _, group) = group.as_ref()?;

        self.queue.borrow_mut().watch.pushed(
            waiting,
            group.grace(),
            #[cfg(all(
                not(feature = "embassy"),
                not(aktor_shared_group),
                any(not(feature = "std"), target_family = "wasm")
            ))]
            group,
        )
    }
}
impl<S: 'static, O: 'static, Role, Clock> PushRequest for AktorLocalRequest<'_, S, O, Role, Clock> {
    type Reply = AktorLocalReply<O, Clock>;

    fn push(self) -> Self::Reply {
        self.push()
    }
}
impl<S: 'static, O: 'static, Role, Clock> Future for AktorLocalRequest<'_, S, O, Role, Clock> {
    type Output = O;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<O> {
        let this = self.get_mut();

        this.prepare_reply();
        if !ready!(this.poll_admit(context, false)) {
            return this.inner.jobs.completion.lost(&mut this.dead, context);
        }
        let output = Pin::new(this.reply.as_mut().unwrap_or_else(|| consumed())).poll(context);

        if output.is_ready() {
            this.submitted = false;
        }

        output
    }
}
impl<'a, S: 'static, Role, Clock> AktorLocalRequest<'a, S, (), Role, Clock> {
    pub(crate) async fn run_interval(mut self) -> bool {
        self.prepare_reply();
        if !poll_fn(|cx| self.poll_admit(cx, true)).await {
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
pub struct RequestSend<'a, S, O, Role = (), Clock = ()>(
    Option<AktorLocalRequest<'a, S, O, Role, Clock>>,
);
impl<S, O, Role, Clock> Unpin for RequestSend<'_, S, O, Role, Clock> {}
impl<S: 'static, O: 'static, Role, Clock> Future for RequestSend<'_, S, O, Role, Clock> {
    type Output = AktorLocalReply<O, Clock>;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<AktorLocalReply<O, Clock>> {
        let this = self.get_mut();
        let Some(request) = &mut this.0 else {
            consumed();
        };

        request.prepare_reply();
        if !ready!(request.poll_admit(context, false)) {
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
pub struct RequestCast<'a, S, Role = (), Clock = ()>(
    Option<AktorLocalRequest<'a, S, (), Role, Clock>>,
);
impl<S, Role, Clock> Unpin for RequestCast<'_, S, Role, Clock> {}
impl<S: 'static, Role, Clock> Future for RequestCast<'_, S, Role, Clock> {
    type Output = ();

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<()> {
        let request = &mut self.get_mut().0;
        let pending = request.as_mut().unwrap_or_else(|| consumed());
        if !ready!(pending.poll_admit(context, false)) {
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
        operation: AktorOperation,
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

impl<O, Clock> AktorLocalReply<O, Clock> {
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
impl<O, Clock> Future for AktorLocalReply<O, Clock> {
    type Output = O;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<O> {
        let this = self.get_mut();

        match this.answer.poll(context) {
            Poll::Ready(Some(value)) => Poll::Ready(value),
            Poll::Ready(None) => this.answer.completion.lost(&mut this.dead, context),
            #[cfg(aktor_shared_group)]
            Poll::Pending
                if this
                    .answer
                    .completion
                    .runner_closed(&mut this.dead, context) =>
            {
                match this.try_take() {
                    Some(value) => Poll::Ready(value),
                    None => this.answer.completion.lost(&mut this.dead, context),
                }
            }
            Poll::Pending => Poll::Pending,
        }
    }
}
impl<O, Clock> Drop for AktorLocalReply<O, Clock> {
    fn drop(&mut self) {
        let previous = self.answer.result.replace(AnswerState::Abandoned);
        drop(previous);
    }
}
