use super::*;
#[cfg(aktor_dedicated)]
use crate::queue::Admission;
use crate::{
    AktorTimeout,
    message::consumed,
    queue::submit::Submission,
    request::PushRequest,
    turn::{DeadCall, ReplyStatus},
};
use core::task::{Context, Poll, ready};
use std::time::Duration;

pub struct Prepared<S, I, Fut> {
    sender: Arc<HandleInner<Message>>,
    operation: AktorOperation,
    input: I,
    factory: fn(AktorTaskState<S>, I) -> Fut,
}
impl<S, I, Fut> Prepared<S, I, Fut> {
    pub fn new<Role>(
        handle: &AktorTask<S, Role>,
        operation: AktorOperation,
        input: I,
        factory: fn(AktorTaskState<S>, I) -> Fut,
    ) -> Self {
        Self {
            sender: handle.inner.clone(),
            operation,
            input,
            factory,
        }
    }
}
impl<S, I, O, Fut> Prepared<S, I, Fut>
where
    S: Send + 'static,
    I: Send + 'static,
    O: Send + 'static,
    Fut: Future<Output = (AktorTaskState<S>, O)> + Send + 'static,
{
    fn submit(self, reply: Option<oneshot::Sender<O>>) -> (Submission<Message>, Wait) {
        let job = Call {
            state: CallState::Queued { input: self.input },
            factory: self.factory,
            reply,
        };
        let wait = Wait {
            dead: DeadCall::default(),
            #[cfg(aktor_dedicated)]
            runner: self
                .sender
                .admission
                .runner()
                .map(|_| self.sender.admission.clone()),
        };
        let submission = Submission::Unsent {
            sender: self.sender,
            message: super::impls::message(self.operation, job),
        };

        (submission, wait)
    }
}
impl<S, I, O, Fut> IntoFuture for Prepared<S, I, Fut>
where
    S: Send + 'static,
    I: Send + 'static,
    O: Send + 'static,
    Fut: Future<Output = (AktorTaskState<S>, O)> + Send + 'static,
{
    type Output = O;
    type IntoFuture = AktorTaskRequest<S, O>;

    fn into_future(self) -> Self::IntoFuture {
        let (sender, receiver) = oneshot::channel();
        let (submission, wait) = self.submit(Some(sender));

        AktorTaskRequest {
            state: PhantomData,
            submission,
            reply: AktorTaskReply {
                receiver,
                wait,
                status: ReplyStatus::Waiting,
            },
        }
    }
}
impl<S, I, Fut> Prepared<S, I, Fut>
where
    S: Send + 'static,
    I: Send + 'static,
    Fut: Future<Output = (AktorTaskState<S>, ())> + Send + 'static,
{
    pub fn cast(self) -> AktorTaskCast<S> {
        let (submission, wait) = self.submit(None);

        AktorTaskCast(submission, wait, PhantomData)
    }
}

struct Wait {
    dead: DeadCall,
    #[cfg(aktor_dedicated)]
    runner: Option<Arc<Admission>>,
}

impl Wait {
    fn poll_submit(
        &mut self,
        submission: &mut Submission<Message>,
        cx: &mut Context<'_>,
    ) -> Poll<()> {
        match submission.poll(cx) {
            Poll::Ready(true) => Poll::Ready(()),
            Poll::Ready(false) => self.lost(cx),
            #[cfg(aktor_dedicated)]
            Poll::Pending => self
                .dead
                .waiting_in_group(cx, self.runner.as_deref().and_then(Admission::runner)),
            #[cfg(not(aktor_dedicated))]
            Poll::Pending => Poll::Pending,
        }
    }

    fn lost<T>(&mut self, cx: &mut Context<'_>) -> Poll<T> {
        #[cfg(aktor_dedicated)]
        {
            self.dead
                .pending_in_group(cx, self.runner.as_deref().and_then(Admission::runner))
        }
        #[cfg(not(aktor_dedicated))]
        {
            self.dead.pending(cx)
        }
    }
}

#[must_use = "await the request, push it, send it or cast it"]
pub struct AktorTaskRequest<S, O> {
    state: PhantomData<fn(S) -> S>,
    submission: Submission<Message>,
    reply: AktorTaskReply<O>,
}
impl<S: Send + 'static, O: Send + 'static> AktorTaskRequest<S, O> {
    pub fn new<I, Fut, Role>(
        handle: &AktorTask<S, Role>,
        operation: AktorOperation,
        input: I,
        factory: fn(AktorTaskState<S>, I) -> Fut,
    ) -> Self
    where
        I: Send + 'static,
        Fut: Future<Output = (AktorTaskState<S>, O)> + Send + 'static,
    {
        Prepared::new(handle, operation, input, factory).into_future()
    }
}
impl<S: 'static, O> AktorTaskRequest<S, O> {
    pub fn timeout(self, duration: Duration) -> AktorTimeout<Self> {
        AktorTimeout::queued(self, duration)
    }

    pub fn send(self) -> AktorTaskSend<S, O> {
        AktorTaskSend(Some(self))
    }

    pub fn push(mut self) -> AktorTaskReply<O> {
        if self.submission.push().is_err() {
            self.reply.status = ReplyStatus::Lost;
        }

        self.reply
    }
}
impl<S: 'static, O> PushRequest for AktorTaskRequest<S, O> {
    type Reply = AktorTaskReply<O>;

    fn push(self) -> Self::Reply {
        self.push()
    }
}
impl<S> AktorTaskRequest<S, ()> {
    pub fn cast(self) -> AktorTaskCast<S> {
        AktorTaskCast(self.submission, self.reply.wait, PhantomData)
    }
}
impl<S: 'static, O> Future for AktorTaskRequest<S, O> {
    type Output = O;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<O> {
        let this = self.get_mut();
        ready!(this.reply.wait.poll_submit(&mut this.submission, cx));
        let output = ready!(Pin::new(&mut this.reply).poll(cx));

        this.submission = Submission::Consumed;
        Poll::Ready(output)
    }
}

#[must_use = "futures do nothing unless you await or poll them"]
pub struct AktorTaskSend<S, O>(Option<AktorTaskRequest<S, O>>);
impl<S: 'static, O> Future for AktorTaskSend<S, O> {
    type Output = AktorTaskReply<O>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let request = &mut self.get_mut().0;
        let active = request.as_mut().unwrap_or_else(|| consumed());

        ready!(active.reply.wait.poll_submit(&mut active.submission, cx));
        Poll::Ready(request.take().unwrap_or_else(|| consumed()).reply)
    }
}

#[must_use = "futures do nothing unless you await or poll them"]
pub struct AktorTaskCast<S>(Submission<Message>, Wait, PhantomData<fn(S) -> S>);
impl<S: 'static> Future for AktorTaskCast<S> {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let Self(submission, wait, _) = self.get_mut();

        wait.poll_submit(submission, cx)
    }
}

#[must_use = "await the reply to receive the operation's result"]
pub struct AktorTaskReply<O> {
    receiver: oneshot::Receiver<O>,
    status: ReplyStatus,
    wait: Wait,
}
impl<O> AktorTaskReply<O> {
    pub fn try_take(&mut self) -> Option<O> {
        if self.status != ReplyStatus::Waiting {
            return None;
        }

        match self.receiver.try_recv() {
            Ok(output) => {
                self.status = ReplyStatus::Taken;
                Some(output)
            }
            Err(oneshot::error::TryRecvError::Empty) => None,
            Err(oneshot::error::TryRecvError::Closed) => {
                self.status = ReplyStatus::Lost;
                None
            }
        }
    }

    pub fn timeout(&mut self, duration: Duration) -> AktorTimeout<&mut Self> {
        AktorTimeout::queued(self, duration)
    }
}
impl<O> Future for AktorTaskReply<O> {
    type Output = O;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        match this.status {
            ReplyStatus::Taken => consumed(),
            ReplyStatus::Lost => return this.wait.lost(cx),
            ReplyStatus::Waiting => {}
        }

        match Pin::new(&mut this.receiver).poll(cx) {
            Poll::Ready(Ok(value)) => {
                this.status = ReplyStatus::Taken;
                Poll::Ready(value)
            }
            Poll::Ready(Err(_)) => {
                this.status = ReplyStatus::Lost;
                this.wait.lost(cx)
            }
            Poll::Pending => {
                #[cfg(aktor_dedicated)]
                if let Some((group, _)) = this.wait.runner.as_deref().and_then(Admission::runner)
                    && this.wait.dead.runner_closed(cx, group)
                {
                    // Tokio can yield for its coop budget before looking for an answer.
                    return match this.try_take() {
                        Some(value) => Poll::Ready(value),
                        None => this.wait.lost(cx),
                    };
                }

                Poll::Pending
            }
        }
    }
}
