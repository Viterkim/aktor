use super::*;
use crate::{call::PushRequest, message::consumed};
use core::{
    future::Future,
    ops::AsyncFnOnce,
    pin::Pin,
    task::{Context, Poll, ready},
};

pub trait Body<S, I, O> {
    fn run(self: Box<Self>, state: &mut S, input: I) -> LocalFuture<'_, O>;
}

pub struct ReadBody<F>(pub F);
impl<S: 'static, I: 'static, O: 'static, F> Body<S, I, O> for ReadBody<F>
where
    F: for<'s> AsyncFnOnce(&'s S, I) -> O + Send + 'static,
{
    fn run(self: Box<Self>, state: &mut S, input: I) -> LocalFuture<'_, O> {
        Box::pin(async move { self.0(state, input).await })
    }
}

pub struct WriteBody<F>(pub F);
impl<S: 'static, I: 'static, O: 'static, F> Body<S, I, O> for WriteBody<F>
where
    F: for<'s> AsyncFnOnce(&'s mut S, I) -> O + Send + 'static,
{
    fn run(self: Box<Self>, state: &mut S, input: I) -> LocalFuture<'_, O> {
        Box::pin(async move { self.0(state, input).await })
    }
}

type Pending<S, I, O> = (I, Box<dyn Body<S, I, O> + Send>);

pub struct Call<S, I, O> {
    pending: Option<Pending<S, I, O>>,
    answer: Option<Arc<Answer<O>>>,
}
impl<S: 'static, I: Send + 'static, O: Send + 'static> Job<S> for Call<S, I, O> {
    fn run<'a>(
        &'a mut self,
        state: &'a mut S,
        hooks: &'a mut CallHooks<S>,
        operation: AktorOperation,
    ) -> LocalFuture<'a, ()> {
        Box::pin(async move {
            let Some((input, body)) = self.pending.take() else {
                consumed()
            };

            let (body, input) = hooks.before_call(state, operation, body, input);

            let output = body.run(state, input).await;

            let output = hooks.after_call(state, operation, output);
            if let Some(answer) = self.answer.take() {
                answer.finish(Ok(output));
            }
        })
    }
}
impl<S, I, O> Drop for Call<S, I, O> {
    fn drop(&mut self) {
        if let Some(answer) = self.answer.take() {
            let lost = answer
                .status
                .state
                .lock(|state| state.borrow().lost.clone());
            answer.finish(Err(lost));
        }
    }
}

impl<O> Answer<O> {
    fn take_ready(&self, mut waker: Option<Waker>) -> Option<Result<O, Option<crate::Delivery>>> {
        self.result.lock(|result| {
            let mut result = result.borrow_mut();
            if let AnswerState::Waiting(waiter) = &mut *result {
                if waker.is_some() {
                    core::mem::swap(waiter, &mut waker);
                }
                return None;
            }

            match core::mem::replace(&mut *result, AnswerState::Consumed) {
                AnswerState::Ready(output) => Some(output),
                AnswerState::Waiting(_) | AnswerState::Abandoned | AnswerState::Consumed => {
                    consumed()
                }
            }
        })
    }

    pub fn finish(&self, output: Result<O, Option<crate::Delivery>>) {
        let previous = self.result.lock(|result| {
            let mut result = result.borrow_mut();
            match *result {
                AnswerState::Waiting(_) => {
                    Ok(core::mem::replace(&mut *result, AnswerState::Ready(output)))
                }
                AnswerState::Ready(_) | AnswerState::Abandoned | AnswerState::Consumed => {
                    Err(output)
                }
            }
        });

        if let Ok(AnswerState::Waiting(Some(waker))) = previous {
            self.status.wake_one(waker);
        }
    }
}

impl<'a, S, I, O, Role> AktorCrossCoreRequest<'a, S, I, O, Role> {
    pub fn new<Member>(
        handle: &'a AktorCrossCore<S, Role, Member>,
        operation: AktorOperation,
        body: Box<dyn Body<S, I, O> + Send>,
        input: I,
    ) -> Self {
        let answer = Arc::new(Answer {
            status: handle.inner.status.clone(),
            result: Mutex::new(RefCell::new(AnswerState::Waiting(None))),
        });

        Self {
            inner: &handle.inner,
            role: PhantomData,
            operation,
            pending: Some(Box::new(Call {
                pending: Some((input, body)),
                answer: Some(answer.clone()),
            })),
            changed: None,
            reply: AktorCrossCoreReply {
                answer,
                closed: None,
                taken: false,
            },
        }
    }
}
impl<'a, S: 'static, I: Send + 'static, O: Send + 'static, Role>
    AktorCrossCoreRequest<'a, S, I, O, Role>
{
    fn refused(&self) -> (crate::delivery::AktorDeliveryError, String) {
        let refused = self
            .inner
            .status
            .state
            .lock(|state| state.borrow().refused.clone());
        crate::Delivery::reported(refused.as_ref())
    }

    fn poll_admit(&mut self, cx: &mut Context<'_>) -> Poll<bool> {
        if self.pending.is_none() {
            return Poll::Ready(true);
        }

        if self.changed.is_none() {
            let admitted = self.try_admit();
            if admitted.is_ready() {
                return admitted;
            }
        }

        self.changed
            .get_or_insert_with(|| Event::listen(&self.inner.space))
            .register(cx);
        self.try_admit()
    }

    fn try_admit(&mut self) -> Poll<bool> {
        let (admitted, wake) = self.inner.queue.lock(|queue| {
            let mut queue = queue.borrow_mut();
            if !queue.open {
                return (Poll::Ready(false), None);
            }

            if !queue.ordinary.admit(false, || Message {
                operation: self.operation,
                job: self.pending.take().unwrap_or_else(|| consumed()),
            }) {
                return (Poll::Pending, None);
            }

            (Poll::Ready(true), queue.owner.take())
        });

        let admitted = ready!(admitted);
        if let Some(wake) = wake {
            self.inner.status.wake_one(wake);
        }
        self.changed = None;
        Poll::Ready(admitted)
    }

    pub fn push(mut self) -> AktorCrossCoreReply<O> {
        if self.changed.is_some() || self.reply.taken {
            consumed();
        }

        let message = Message {
            operation: self.operation,
            job: self.pending.take().unwrap_or_else(|| consumed()),
        };

        match self.inner.commit_push(message) {
            Ok(Some(wake)) => self.inner.status.wake_one(wake),
            Ok(None) => {}
            Err(_message) => {
                let refused = self
                    .inner
                    .status
                    .state
                    .lock(|state| state.borrow().refused.clone());
                self.reply.answer.finish(Err(refused));
            }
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
impl<S: 'static, I: Send + 'static, O: Send + 'static, Role> Future
    for AktorCrossCoreRequest<'_, S, I, O, Role>
{
    type Output = Result<O, (crate::delivery::AktorDeliveryError, alloc::string::String)>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        if this.reply.taken {
            consumed();
        }

        if !ready!(this.poll_admit(cx)) {
            this.reply.taken = true;
            return Poll::Ready(Err(this.refused()));
        }
        Pin::new(&mut this.reply).poll(cx)
    }
}

impl<O> AktorCrossCoreReply<O> {
    pub fn try_take(
        &mut self,
    ) -> Option<Result<O, (crate::delivery::AktorDeliveryError, alloc::string::String)>> {
        if self.taken {
            return None;
        }
        self.take(None)
    }

    fn take(
        &mut self,
        waker: Option<Waker>,
    ) -> Option<Result<O, (crate::delivery::AktorDeliveryError, alloc::string::String)>> {
        let output = match self.answer.take_ready(waker) {
            Some(output) => output,
            None => {
                let lost = self.answer.status.state.lock(|state| {
                    let state = state.borrow();
                    state
                        .completed
                        .as_ref()?
                        .is_err()
                        .then(|| state.lost.clone())
                })?;

                // The owner may have answered between our first check and its exit.
                self.answer.take_ready(None).unwrap_or(Err(lost))
            }
        };

        self.taken = true;
        Some(match output {
            Ok(value) => Ok(value),
            Err(outcome) => Err(crate::Delivery::reported(outcome.as_ref())),
        })
    }
}
impl<O> Future for AktorCrossCoreReply<O> {
    type Output = Result<O, (crate::delivery::AktorDeliveryError, alloc::string::String)>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();

        if this.taken {
            consumed();
        }
        if let Some(output) = this.try_take() {
            return Poll::Ready(output);
        }
        this.closed
            .get_or_insert_with(|| Event::listen(&this.answer.status.changed))
            .register(cx);
        match this.take(Some(cx.waker().clone())) {
            Some(output) => Poll::Ready(output),
            None => Poll::Pending,
        }
    }
}
impl<O> Drop for AktorCrossCoreReply<O> {
    fn drop(&mut self) {
        let previous = self
            .answer
            .result
            .lock(|result| core::mem::replace(&mut *result.borrow_mut(), AnswerState::Abandoned));

        drop(previous);
    }
}

#[cfg(all(test, feature = "std"))]
mod tests {
    use super::*;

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
                self.0.finish(Ok(7));
                self.1.state.lock(|state| {
                    state.borrow_mut().completed = Some(Err(er_new!(RunErr::new(None)).into()));
                });
            }
        }

        let (actor, _owner) = channel::<()>(1).unwrap();
        let mut reply = AktorCrossCoreReply {
            answer: Arc::new(Answer {
                status: actor.inner.status.clone(),
                result: Mutex::new(RefCell::new(AnswerState::Waiting(None))),
            }),
            closed: None,
            taken: false,
        };
        let exit = OwnerExit(reply.answer.clone(), reply.answer.status.clone());
        let waker = Waker::from(std::sync::Arc::new(exit));
        assert!(reply.take(Some(waker)).is_none());

        assert_eq!(reply.take(Some(Waker::noop().clone())), Some(Ok(7)));
    }
}
