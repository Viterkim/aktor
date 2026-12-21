use super::*;
#[cfg(feature = "std")]
use crate::{AktorPhase, panic::panic_texts};
use crate::{call::PushRequest, message::consumed};
use core::{
    future::poll_fn,
    ops::AsyncFnOnce,
    pin::Pin,
    task::{Context, ready},
};

impl<'a, S: 'static, O: 'static, Role> AktorLocalRequest<'a, S, O, Role> {
    pub fn new<F, I, Member>(
        handle: &'a AktorLocal<S, Role, Member>,
        operation: AktorOperation,
        function: F,
        input: I,
    ) -> Self
    where
        F: for<'s> AsyncFnOnce(&'s mut S, I) -> O + 'static,
        I: 'static,
    {
        let answer = Rc::new(Call {
            completion: handle.inner.jobs.completion.clone(),
            result: RefCell::new(AnswerState::Waiting(None)),
            function: Cell::new(Some((function, input))),
        });

        Self {
            inner: &handle.inner,
            role: PhantomData,
            call: Some(Message {
                operation,
                job: answer.clone(),
            }),
            reply: AktorLocalReply {
                answer,
                dead: Dead::new(operation),
            },
            space: None,
        }
    }

    pub fn push(mut self) -> AktorLocalReply<O> {
        if self.space.is_some() || self.call.is_none() {
            consumed();
        }

        if self.inner.jobs.is_open() {
            let piled_up = self
                .inner
                .queue
                .borrow_mut()
                .push(self.call.take().unwrap_or_else(|| consumed()));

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
        }

        self.reply
    }

    #[cfg(all(feature = "std", not(aktor_host_producer)))]
    fn late_call(&self) {
        let Some((name, _, group)) = self.inner.jobs.completion.group.borrow().clone() else {
            return;
        };

        let operation = self.call.as_ref().unwrap_or_else(|| consumed()).operation;
        match group {
            StopSignal::Local(kill) => kill.late_call(&name, operation),
            #[cfg(any(
                all(any(feature = "tokio", feature = "bevy"), not(target_family = "wasm")),
                aktor_browser_local
            ))]
            StopSignal::Native(kill) => kill.late_call(&name, operation),
        }
    }

    fn poll_admit(&mut self, context: &mut Context<'_>, interval: bool) -> Poll<bool> {
        if self.call.is_none() {
            return Poll::Ready(true);
        }

        #[cfg(aktor_browser_local)]
        if self
            .inner
            .jobs
            .completion
            .runner_closed(&mut self.reply.dead, context)
        {
            return self.refuse(interval);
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

    fn refuse(&mut self, _interval: bool) -> Poll<bool> {
        #[cfg(all(feature = "std", not(aktor_host_producer)))]
        if !_interval && self.space.is_none() {
            self.late_call();
        }

        self.space = None;
        self.call.take();
        Poll::Ready(false)
    }

    fn try_admit(&mut self, interval: bool) -> Poll<bool> {
        if !self.inner.jobs.is_open() {
            return self.refuse(interval);
        }

        let admitted = self
            .inner
            .queue
            .borrow_mut()
            .admit(interval, || self.call.take().unwrap_or_else(|| consumed()));

        if admitted {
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
impl<S: 'static, O: 'static, Role> PushRequest for AktorLocalRequest<'_, S, O, Role> {
    type Reply = AktorLocalReply<O>;

    fn push(self) -> Self::Reply {
        self.push()
    }
}
impl<S: 'static, O: 'static, Role> Future for AktorLocalRequest<'_, S, O, Role> {
    type Output = O;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<O> {
        let this = self.get_mut();

        ready!(this.poll_admit(context, false));
        Pin::new(&mut this.reply).poll(context)
    }
}
impl<'a, S: 'static, Role> AktorLocalRequest<'a, S, (), Role> {
    pub(crate) async fn run_interval(mut self) -> bool {
        if !poll_fn(|cx| self.poll_admit(cx, true)).await {
            return false;
        }

        poll_fn(|cx| self.reply.answer.poll(cx)).await.is_some()
    }
}

impl<O, Input: ?Sized> Call<O, Input> {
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
            #[cfg(feature = "std")]
            panic::wake_each([waker], |payload| {
                self.completion
                    .record_background(er_new!(AktorPhase::Drop, panic_texts(payload)));
            });
            #[cfg(not(feature = "std"))]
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

impl<S, F, I, O> Job<S> for Call<O, Cell<Option<(F, I)>>>
where
    F: for<'s> AsyncFnOnce(&'s mut S, I) -> O,
{
    fn close(&self) {
        let input = self.function.take();
        self.settle(AnswerState::Lost);
        drop(input);
    }

    fn run<'s>(
        &'s self,
        state: &'s mut S,
        hooks: &'s mut hooks::CallHooks<S>,
        operation: AktorOperation,
    ) -> LocalFuture<'s, ()> {
        Box::pin(async move {
            if let Some((function, input)) = self.function.take() {
                let (function, input) = hooks.before_call(state, operation, function, input);

                let output = function(state, input).await;

                let output = hooks.after_call(state, operation, output);
                self.settle(AnswerState::Ready(output));
            }
        })
    }
}

impl<O> AktorLocalReply<O> {
    pub fn try_take(&mut self) -> Option<O> {
        self.answer.try_take()
    }
}
impl<O> Future for AktorLocalReply<O> {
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
impl<O> Drop for AktorLocalReply<O> {
    fn drop(&mut self) {
        let previous = self.answer.result.replace(AnswerState::Abandoned);
        drop(previous);
    }
}
