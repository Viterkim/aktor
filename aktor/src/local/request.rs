use super::*;
#[cfg(feature = "std")]
use crate::{AktorPhase, panic::panics_in};
use crate::{
    call::{PushRequest, Request, Start, Unsent},
    message::{
        body::{Packed, boxed_closure},
        consumed,
    },
};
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
        let call = Packed::new(input, function);
        Self::with(handle, operation, boxed_closure::<S, F, I, O>, call)
    }

    pub fn with<I: 'static, Member>(
        handle: &'a AktorLocal<S, Role, Member>,
        operation: AktorOperation,
        run: Run<I, O>,
        call: I,
    ) -> Self {
        let answer = Rc::new(Call {
            completion: handle.inner.completion.clone(),
            result: RefCell::new(AnswerState::Waiting(StoredWaker::default())),
            work: Pending {
                call: Cell::new(Some(call)),
                run,
            },
        });

        Self {
            submission: Submission {
                inner: &handle.inner,
                message: Some(Message {
                    operation,
                    job: answer.clone(),
                }),
                queued_id: None,
            },
            reply: AktorLocalReply {
                answer,
                dead: Dead::new(operation),
            },
            role: PhantomData,
        }
    }

    pub fn push(mut self) -> AktorLocalReply<O> {
        self.submission.push();
        self.reply
    }
}

impl Submission<'_> {
    fn push(&mut self) {
        let message = self.message.take().unwrap_or_else(|| consumed());
        if !self.inner.is_open() {
            self.inner.completion.late_call(message.operation);
            return;
        }

        let piled_up = self.inner.queue.borrow_mut().push(message);
        if let Some(waiting) = piled_up
            && let Some(stuck) = self.inner.pushed(waiting)
        {
            self.inner.stuck(stuck);
        } else {
            self.inner.wake_owner();
        }
    }
}
impl Drop for Submission<'_> {
    fn drop(&mut self) {
        let Some(id) = self.queued_id else {
            return;
        };
        let withdrawn = self.inner.queue.borrow_mut().withdraw(id);
        drop(withdrawn);
    }
}
impl Completion {
    pub fn late_call(&self, operation: AktorOperation) -> bool {
        let Some((name, _, group)) = self.group.borrow().clone() else {
            return false;
        };

        match group {
            StopSignal::Local(kill) => kill.late_call(&name, operation),
            #[cfg(any(aktor_task, aktor_browser_local))]
            StopSignal::Native(kill) => kill.late_call(&name, operation),
        }
    }

    pub fn late_input(&self, operation: AktorOperation) {
        let Some((name, _, group)) = self.group.borrow().clone() else {
            return;
        };

        match group {
            StopSignal::Local(kill) => kill.late_input(&name, operation),
            #[cfg(any(aktor_task, aktor_browser_local))]
            StopSignal::Native(kill) => kill.late_input(&name, operation),
        }
    }
}

impl Shared {
    fn pushed(&self, waiting: usize) -> Option<crate::report::Stuck> {
        let group = self.completion.group.borrow();
        let (_, _, group) = group.as_ref()?;
        let grace = group.grace()?;

        #[cfg(aktor_instant)]
        let now = &clock::now();
        #[cfg(not(aktor_instant))]
        let now = group;

        self.queue.borrow_mut().watch.pushed(waiting, grace, now)
    }
}
impl<S: 'static, O: 'static, Role> PushRequest for AktorLocalRequest<'_, S, O, Role> {
    type Reply = AktorLocalReply<O>;

    fn push(self) -> Self::Reply {
        self.push()
    }
}
impl<S: 'static, O: 'static, Role> Request for AktorLocalRequest<'_, S, O, Role> {
    type Call<T, Input> = Unsent<T, Input, Self>;
    type Sent = Self;
    type Body = ();
}
impl<S: 'static, O: 'static, Role> Start for AktorLocalRequest<'_, S, O, Role> {
    fn start(self) -> Self {
        self
    }
}
impl<S: 'static, O: 'static, Role> Future for AktorLocalRequest<'_, S, O, Role> {
    type Output = O;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<O> {
        let this = self.get_mut();
        let inner = this.submission.inner;

        #[cfg(aktor_browser_local)]
        let runner_closed = this.submission.message.is_some()
            && inner
                .completion
                .runner_closed(&mut this.reply.dead, context);
        #[cfg(not(aktor_browser_local))]
        let runner_closed = false;

        if let Some(message) = this.submission.message.take() {
            if runner_closed || !inner.is_open() {
                inner.completion.late_call(message.operation);
            } else {
                this.submission.queued_id = Some(inner.queue.borrow_mut().enter(message));
                inner.wake_owner();
            }
        }

        let output = ready!(Pin::new(&mut this.reply).poll(context));
        this.submission.queued_id = None;
        Poll::Ready(output)
    }
}
impl<'a, S: 'static, Role> AktorLocalRequest<'a, S, (), Role> {
    pub(crate) async fn run_interval(mut self) -> bool {
        let inner = self.submission.inner;
        let message = self.submission.message.take().unwrap_or_else(|| consumed());
        if !inner.is_open() {
            return false;
        }

        inner.queue.borrow_mut().tick(message);
        inner.wake_owner();

        let answered = poll_fn(|cx| self.reply.answer.poll(cx)).await.is_some();
        answered || inner.is_open()
    }
}

impl<O, Work: ?Sized> Call<O, Work> {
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

    fn finish(&self, answer: AnswerState<O>) {
        let mut result = self.result.borrow_mut();
        let AnswerState::Waiting(waker) = &mut *result else {
            return;
        };

        let waker = waker.take();
        *result = answer;
        drop(result);

        waker.wake(|payload| self.completion.caught(payload));
    }

    fn poll(&self, context: &mut Context<'_>) -> Poll<Option<O>> {
        if let Some(output) = self.try_take() {
            return Poll::Ready(Some(output));
        }

        let replacement = StoredWaker::of(context);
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

impl<I, O> Answers<O> for Call<O, Pending<I, O>> {
    fn answer(&self, output: O) {
        self.finish(AnswerState::Ready(output));
    }
}

impl<I, O> Job for Call<O, Pending<I, O>> {
    fn close(&self) {
        let Some(call) = self.work.call.take() else {
            return self.finish(AnswerState::Lost);
        };
        let discard = |call| {
            self.finish(AnswerState::Lost);
            drop(call);
        };

        #[cfg(feature = "std")]
        panic::run_each([call], discard, |payload| {
            self.completion
                .record_background(er_new!(AktorPhase::Drop, panics_in(payload)));
        });
        #[cfg(not(feature = "std"))]
        discard(call);
    }

    fn run<'s>(
        &'s self,
        state: &'s mut dyn Any,
        hooks: &'s mut hooks::CallHooks<dyn Any>,
        operation: AktorOperation,
    ) -> LocalFuture<'s, ()> {
        self.work.run(state, hooks, operation, self)
    }
}

impl<I, O> Pending<I, O> {
    pub fn run<'a>(
        &self,
        state: &'a mut dyn Any,
        hooks: &'a mut hooks::CallHooks<dyn Any>,
        operation: AktorOperation,
        answer: &'a dyn Answers<O>,
    ) -> LocalFuture<'a, ()> {
        let call = self.call.take().unwrap_or_else(|| consumed());
        let around = Around {
            hooks: hooks.around(),
            operation,
            answer: Some(answer),
        };

        (self.run)(state, call, around)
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

shows! {
    ['a, S, O, Role] AktorLocalRequest<'a, S, O, Role>;
}
#[cfg(feature = "std")]
shows! {
    [O] AktorLocalReply<O> (reply => call: reply.dead.call());
}
#[cfg(not(feature = "std"))]
shows! {
    [O] AktorLocalReply<O>;
}
