use super::*;
#[cfg(feature = "std")]
use crate::local::panic;
use crate::{
    call::{PushRequest, Request, Start, Unsent},
    local::Pending,
    message::{
        body::{Answers, Body, Packed, boxed},
        consumed,
    },
};
use core::{
    cell::Cell,
    future::Future,
    pin::Pin,
    task::{Context, Poll, ready},
};

struct Call<I, O> {
    work: Pending<I, O>,
    answer: Arc<Answer<O>>,
}
impl<I: Send, O: Send> Job for Call<I, O> {
    fn run<'a>(
        &'a self,
        state: &'a mut dyn Any,
        hooks: &'a mut CallHooks<dyn Any>,
        operation: AktorOperation,
    ) -> LocalFuture<'a, ()> {
        self.work.run(state, hooks, operation, &*self.answer)
    }
}
impl<I, O> Drop for Call<I, O> {
    fn drop(&mut self) {
        let Some(call) = self.work.call.take() else {
            return self.answer.finish(None);
        };

        let discard = |call| {
            self.answer.finish(None);
            drop(call);
        };

        #[cfg(feature = "std")]
        panic::run_each([call], discard, |payload| {
            self.answer.status.secondary(payload)
        });
        #[cfg(not(feature = "std"))]
        discard(call);
    }
}
impl<O> Answers<O> for Answer<O> {
    fn answer(&self, output: O) {
        self.finish(Some(output));
    }
}

impl<O> Answer<O> {
    fn take_ready(&self, mut waker: StoredWaker) -> Option<Option<O>> {
        lock::with(&self.result, |result| {
            if let AnswerState::Waiting(waiter) = result {
                if !waker.is_empty() {
                    core::mem::swap(waiter, &mut waker);
                }
                return None;
            }

            match core::mem::replace(result, AnswerState::Consumed) {
                AnswerState::Ready(output) => Some(output),
                AnswerState::Waiting(_) | AnswerState::Abandoned | AnswerState::Consumed => {
                    consumed()
                }
            }
        })
    }

    pub fn finish(&self, output: Option<O>) {
        let previous = lock::with(&self.result, |result| match result {
            AnswerState::Waiting(_) => Ok(core::mem::replace(result, AnswerState::Ready(output))),
            AnswerState::Ready(_) | AnswerState::Abandoned | AnswerState::Consumed => Err(output),
        });

        if let Ok(AnswerState::Waiting(waker)) = previous {
            self.status.wake_one(waker);
        }
    }
}

impl<'a, S, I, O, Role> AktorCrossCoreRequest<'a, S, I, O, Role> {
    pub fn new<F, Member>(
        handle: &'a AktorCrossCore<S, Role, Member>,
        operation: AktorOperation,
        function: F,
        input: I,
    ) -> Self
    where
        F: Body<S, I, O>,
        S: 'static,
        I: Send + 'static,
        O: Send + 'static,
    {
        let answer = Arc::new(Answer {
            status: handle.inner.status.clone(),
            result: lock::new(AnswerState::Waiting(StoredWaker::default())),
        });

        Self {
            role: PhantomData,
            operation,
            pending: Some(Box::new(Call {
                work: Pending {
                    call: Cell::new(Some(Packed::new(input, function.kept()))),
                    run: boxed::<S, I, O, F>,
                },
                answer: answer.clone(),
            })),
            reply: AktorCrossCoreReply {
                answer,
                closed: None,
                status: ReplyStatus::Waiting,
                dead: Dead::new(operation),
            },
            submission: Submission {
                inner: &handle.inner,
                queued_id: None,
            },
        }
    }
}
impl<'a, S: 'static, I: Send + 'static, O: Send + 'static, Role>
    AktorCrossCoreRequest<'a, S, I, O, Role>
{
    pub fn push(mut self) -> AktorCrossCoreReply<O> {
        let inner = self.submission.inner;
        let message = Message {
            operation: self.operation,
            job: self.pending.take().unwrap_or_else(|| consumed()),
        };

        match inner.commit_push(message) {
            Ok(wake) => inner.status.wake_one(wake),
            Err(_message) => inner.status.late_call(self.operation),
        }

        self.reply
    }
}
impl<S: 'static, I: Send + 'static, O: Send + 'static, Role> PushRequest
    for AktorCrossCoreRequest<'_, S, I, O, Role>
{
    type Reply = AktorCrossCoreReply<O>;

    fn push(self) -> Self::Reply {
        self.push()
    }
}
impl<S: 'static, I: Send + 'static, O: Send + 'static, Role> Request
    for AktorCrossCoreRequest<'_, S, I, O, Role>
{
    type Call<T, Input> = Unsent<T, Input, Self>;
    type Sent = Self;
    type Body = ();
}
impl<S: 'static, I: Send + 'static, O: Send + 'static, Role> Start
    for AktorCrossCoreRequest<'_, S, I, O, Role>
{
    fn start(self) -> Self {
        self
    }
}
impl<S: 'static, I: Send + 'static, O: Send + 'static, Role> Future
    for AktorCrossCoreRequest<'_, S, I, O, Role>
{
    type Output = O;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<O> {
        let this = self.get_mut();

        if let Some(job) = this.pending.take() {
            this.submission.enter(Message {
                operation: this.operation,
                job,
            });
        }

        let output = ready!(Pin::new(&mut this.reply).poll(cx));
        this.submission.queued_id = None;
        Poll::Ready(output)
    }
}

impl Submission<'_> {
    fn enter(&mut self, message: Message) {
        let result = lock::with(&self.inner.queue, |queue| {
            if !queue.open {
                return Err(message);
            }

            self.queued_id = Some(queue.calls.enter(message));
            Ok(queue.wake_idle())
        });

        match result {
            Ok(wake) => self.inner.status.wake_one(wake),
            Err(message) => {
                let operation = message.operation;
                drop(message);
                self.inner.status.late_call(operation);
            }
        }
    }
}
impl Drop for Submission<'_> {
    fn drop(&mut self) {
        if let Some(id) = self.queued_id {
            let withdrawn = lock::with(&self.inner.queue, |queue| queue.calls.withdraw(id));
            drop(withdrawn);
        }
    }
}

impl Status {
    pub fn late_call(&self, operation: AktorOperation) {
        if let Some((name, on_failure)) = lock::with(&self.state, |state| {
            let calls = state.embassy.as_mut()?;
            calls
                .warned
                .insert(operation.caller)
                .then(|| (calls.name.clone(), calls.on_failure))
        }) {
            crate::report::late_call(on_failure, &name, operation);
        }
    }
}

impl<O> AktorCrossCoreReply<O> {
    pub fn try_take(&mut self) -> Option<O> {
        if self.status != ReplyStatus::Waiting {
            return None;
        }
        self.take(StoredWaker::default())
    }

    fn take(&mut self, waker: StoredWaker) -> Option<O> {
        let output = match self.answer.take_ready(waker) {
            Some(output) => output,
            None => {
                let failed = lock::with(&self.answer.status.state, |state| {
                    state.completed.as_ref().is_some_and(Result::is_err)
                });
                if !failed {
                    return None;
                }

                // The actor may have answered between our first check and its exit.
                self.answer.take_ready(StoredWaker::default()).flatten()
            }
        };

        self.status = match &output {
            Some(_) => ReplyStatus::Taken,
            None => ReplyStatus::Lost,
        };
        drop(self.closed.take());
        output
    }
}
impl<O> Future for AktorCrossCoreReply<O> {
    type Output = O;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<O> {
        let this = self.get_mut();

        if let Some(output) = this.try_take() {
            return Poll::Ready(output);
        }
        match this.status {
            ReplyStatus::Taken => consumed(),
            ReplyStatus::Lost => return this.dead.pending(cx),
            ReplyStatus::Waiting => {}
        }

        this.closed
            .get_or_insert_with(|| Event::listen(&this.answer.status.changed))
            .register(cx);

        match this.take(StoredWaker::of(cx)) {
            Some(output) => Poll::Ready(output),
            None if this.status == ReplyStatus::Lost => this.dead.pending(cx),
            None => Poll::Pending,
        }
    }
}
impl<O> Drop for AktorCrossCoreReply<O> {
    fn drop(&mut self) {
        let previous = lock::with(&self.answer.result, |result| {
            core::mem::replace(result, AnswerState::Abandoned)
        });

        drop(previous);
    }
}

shows! {
    ['a, S, I, O, Role] AktorCrossCoreRequest<'a, S, I, O, Role> (request => call: request.operation.name);
}
#[cfg(feature = "std")]
shows! {
    [O] AktorCrossCoreReply<O> (reply => call: reply.dead.call());
}
#[cfg(not(feature = "std"))]
shows! {
    [O] AktorCrossCoreReply<O>;
}

#[cfg(all(test, feature = "std"))]
mod tests {
    use super::*;
    use core::task::Waker;

    #[test]
    fn answer_during_owner_exit() {
        struct OwnerExit(Arc<Answer<u8>>, Arc<Status>);
        impl std::task::Wake for OwnerExit {
            fn wake(self: std::sync::Arc<Self>) {
                panic!("owner answered before the waiter was replaced");
            }
        }
        impl Drop for OwnerExit {
            fn drop(&mut self) {
                self.0.finish(Some(7));
                lock::with(&self.1.state, |state| {
                    let failure = er_new!(crate::local::OwnerError::Runner);
                    state.completed = Some(Err(failure.into()));
                });
            }
        }

        let (actor, _owner) = channel::<()>(1, None);
        let mut reply = AktorCrossCoreReply {
            answer: Arc::new(Answer {
                status: actor.inner.status.clone(),
                result: lock::new(AnswerState::Waiting(StoredWaker::default())),
            }),
            closed: None,
            status: ReplyStatus::Waiting,
            dead: Dead::new(AktorOperation::INTERVAL),
        };
        let exit = OwnerExit(reply.answer.clone(), reply.answer.status.clone());
        let waker = Waker::from(std::sync::Arc::new(exit));
        assert!(reply.take(StoredWaker::from(waker)).is_none());

        assert_eq!(
            reply.take(StoredWaker::from(Waker::noop().clone())),
            Some(7)
        );
    }
}
