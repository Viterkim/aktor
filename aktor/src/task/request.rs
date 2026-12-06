use super::*;
use crate::{
    AktorTimeout,
    message::consumed,
    queue::{Admission, submit::Submission},
    turn::{DeadCall, ReplyStatus},
};
use core::task::{Context, Poll, ready};
use std::time::Duration;

pub struct Prepared<S, I, Fut> {
    sender: Arc<HandleInner<Message<S>>>,
    operation: Operation,
    input: I,
    factory: fn(AktorTaskState<S>, I) -> Fut,
}
impl<S, I, Fut> Prepared<S, I, Fut> {
    pub fn new<Role>(
        handle: &AktorTask<S, Role>,
        operation: Operation,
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
    /// Hands back the call's one admission clone, for the reply or cast that outlives the queue.
    fn submit(self, reply: Option<oneshot::Sender<O>>) -> (Pending<S>, Arc<Admission>) {
        let job = Call {
            state: CallState::Queued { input: self.input },
            factory: self.factory,
            reply,
        };
        let admission = self.sender.admission.clone();
        let pending = Pending {
            submission: Submission::Unsent {
                sender: self.sender,
                message: Message {
                    operation: self.operation,
                    job: Box::pin(job),
                },
            },
            dead: Default::default(),
        };

        (pending, admission)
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
        let (pending, admission) = self.submit(Some(sender));

        AktorTaskRequest {
            pending,
            reply: AktorTaskReply {
                receiver,
                admission,
                status: ReplyStatus::Waiting,
                dead: Default::default(),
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
        let (pending, admission) = self.submit(None);

        AktorTaskCast(pending, admission)
    }
}

/// Borrows the admission from the reply or the cast next to it, a call clones it once.
struct Pending<S> {
    submission: Submission<Message<S>>,
    dead: DeadCall,
}
impl<S: 'static> Pending<S> {
    fn poll(&mut self, admission: &Admission, cx: &mut Context<'_>) -> Poll<()> {
        match self.submission.poll(admission, cx) {
            Poll::Ready(true) => Poll::Ready(()),
            Poll::Ready(false) => {
                #[cfg(aktor_dedicated)]
                {
                    self.dead.pending_in_group(cx, admission.runner())
                }
                #[cfg(not(aktor_dedicated))]
                {
                    self.dead.pending(cx)
                }
            }
            Poll::Pending => {
                #[cfg(aktor_dedicated)]
                {
                    self.dead.waiting_in_group(cx, admission.runner())
                }
                #[cfg(not(aktor_dedicated))]
                {
                    Poll::Pending
                }
            }
        }
    }
}

#[must_use = "await the request, or explicitly send or cast it"]
pub struct AktorTaskRequest<S, O> {
    pending: Pending<S>,
    reply: AktorTaskReply<O>,
}
impl<S: Send + 'static, O: Send + 'static> AktorTaskRequest<S, O> {
    pub fn new<I, Fut, Role>(
        handle: &AktorTask<S, Role>,
        operation: Operation,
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
}
impl<S> AktorTaskRequest<S, ()> {
    pub fn cast(self) -> AktorTaskCast<S> {
        AktorTaskCast(self.pending, self.reply.admission)
    }
}
impl<S: 'static, O> Future for AktorTaskRequest<S, O> {
    type Output = O;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<O> {
        let this = self.get_mut();
        ready!(this.pending.poll(&this.reply.admission, cx));
        let output = ready!(Pin::new(&mut this.reply).poll(cx));

        this.pending.submission = Submission::Consumed;
        Poll::Ready(output)
    }
}

#[must_use = "futures do nothing unless you await or poll them"]
pub struct AktorTaskSend<S, O>(Option<AktorTaskRequest<S, O>>);
impl<S: 'static, O> Future for AktorTaskSend<S, O> {
    type Output = AktorTaskReply<O>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let request = &mut self.get_mut().0;
        let AktorTaskRequest { pending, reply } = request.as_mut().unwrap_or_else(|| consumed());

        ready!(pending.poll(&reply.admission, cx));
        Poll::Ready(request.take().unwrap_or_else(|| consumed()).reply)
    }
}

#[must_use = "futures do nothing unless you await or poll them"]
pub struct AktorTaskCast<S>(Pending<S>, Arc<Admission>);
impl<S: 'static> Future for AktorTaskCast<S> {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let Self(pending, admission) = self.get_mut();

        pending.poll(admission, cx)
    }
}

pub struct AktorTaskReply<O> {
    receiver: oneshot::Receiver<O>,
    admission: Arc<Admission>,
    status: ReplyStatus,
    dead: crate::turn::DeadCall,
}
impl<O> AktorTaskReply<O> {
    fn lost(&mut self, cx: &mut Context<'_>) -> Poll<O> {
        #[cfg(aktor_dedicated)]
        {
            self.dead.pending_in_group(cx, self.admission.runner())
        }
        #[cfg(not(aktor_dedicated))]
        {
            self.dead.pending(cx)
        }
    }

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
            ReplyStatus::Lost => return this.lost(cx),
            ReplyStatus::Waiting => {}
        }

        match Pin::new(&mut this.receiver).poll(cx) {
            Poll::Ready(Ok(value)) => {
                this.status = ReplyStatus::Taken;
                Poll::Ready(value)
            }
            Poll::Ready(Err(_)) => {
                this.status = ReplyStatus::Lost;
                this.lost(cx)
            }
            Poll::Pending => {
                #[cfg(aktor_dedicated)]
                {
                    this.dead.waiting_in_group(cx, this.admission.runner())
                }
                #[cfg(not(aktor_dedicated))]
                {
                    Poll::Pending
                }
            }
        }
    }
}
