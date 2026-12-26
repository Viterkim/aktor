use super::*;
#[cfg(aktor_threads)]
use crate::queue::Admission;
use crate::{
    call::{Names, PushRequest, Request, Start, Unsent},
    message::{ReplyStatus, body::Lend, completion::Answer, consumed},
    queue::submit::{Submission, refused},
    turn::DeadCall,
};
use core::task::{Context, Poll, ready};

pub struct Prepared<S, I, O, Body: ?Sized> {
    sender: Arc<HandleInner<Message>>,
    operation: AktorOperation,
    input: I,
    output: PhantomData<fn(S) -> O>,
    body: PhantomData<Body>,
}
impl<S, I, O, Body: ?Sized> Prepared<S, I, O, Body> {
    #[inline(always)]
    pub fn new<Role>(handle: &AktorOnTask<S, Role>, operation: AktorOperation, input: I) -> Self {
        Self {
            sender: handle.inner.clone(),
            operation,
            input,
            output: PhantomData,
            body: PhantomData,
        }
    }
}
impl<S, I, O, F, Fut> Request for Prepared<S, I, O, Names<'_, (F, Fut)>> {
    type Call<T, Input> = Unsent<T, Input, Self>;
    type Sent = AktorOnTaskRequest<S, O>;
    type Body = Fut;
}
impl<S, I, O, F, Fut> Start for Prepared<S, I, O, Names<'_, (F, Fut)>>
where
    S: Send + 'static,
    I: Send + 'static,
    O: Send + 'static,
    F: Lend<AktorOnTaskState<S>, I, O>,
    Fut: Future<Output = (AktorOnTaskState<S>, O)> + Send + 'static,
{
    #[inline(always)]
    fn start(self) -> AktorOnTaskRequest<S, O> {
        request(
            self.sender,
            self.operation,
            F::lend::<Fut>,
            self.input,
            Theirs::default(),
        )
    }

    #[inline(always)]
    fn start_polled(self, cx: &Context<'_>) -> AktorOnTaskRequest<S, O> {
        request(
            self.sender,
            self.operation,
            F::lend::<Fut>,
            self.input,
            Theirs::try_of(cx),
        )
    }
}

fn request<S, I, O>(
    sender: Arc<HandleInner<Message>>,
    operation: AktorOperation,
    begin: Begin<S, I, O>,
    input: I,
    waiting: Theirs,
) -> AktorOnTaskRequest<S, O>
where
    S: Send + 'static,
    I: Send + 'static,
    O: Send + 'static,
{
    let listens = !waiting.is_empty();
    let packet = Arc::new(Packet::new(begin, input, waiting));
    let wait = Wait {
        dead: DeadCall::new(operation),
        #[cfg(aktor_threads)]
        runner: sender.admission.runner().map(|_| sender.admission.clone()),
    };

    AktorOnTaskRequest {
        state: PhantomData,
        submission: Submission::Unsent {
            sender,
            message: Message::new(operation, packet.clone()),
        },
        reply: AktorOnTaskReply {
            answer: packet,
            wait,
            status: ReplyStatus::Waiting,
            listens,
        },
    }
}

struct Wait {
    dead: DeadCall,
    #[cfg(aktor_threads)]
    runner: Option<Arc<Admission>>,
}
impl Wait {
    fn poll_submit(
        &mut self,
        submission: &mut Submission<Message>,
        cx: &mut Context<'_>,
    ) -> Poll<()> {
        match submission.poll(cx, refused) {
            Poll::Ready(true) => Poll::Ready(()),
            Poll::Ready(false) => self.lost(cx),
            #[cfg(aktor_threads)]
            Poll::Pending => self
                .dead
                .waiting_in_group(cx, self.runner.as_deref().and_then(Admission::runner)),
            #[cfg(not(aktor_threads))]
            Poll::Pending => Poll::Pending,
        }
    }

    fn lost<T>(&mut self, cx: &mut Context<'_>) -> Poll<T> {
        #[cfg(aktor_threads)]
        {
            self.dead
                .pending_in_group(cx, self.runner.as_deref().and_then(Admission::runner))
        }
        #[cfg(not(aktor_threads))]
        {
            self.dead.pending(cx)
        }
    }
}

#[must_use = "await the request or push it"]
pub struct AktorOnTaskRequest<S, O> {
    state: PhantomData<fn(S) -> S>,
    // The reply goes first when both drop, or the call that leaves the line wakes whoever just dropped it.
    reply: AktorOnTaskReply<O>,
    submission: Submission<Message>,
}
impl<S: Send + 'static, O: Send + 'static> AktorOnTaskRequest<S, O> {
    pub fn new<I, Fut, Role>(
        handle: &AktorOnTask<S, Role>,
        operation: AktorOperation,
        input: I,
        factory: fn(AktorOnTaskState<S>, I) -> Fut,
    ) -> Self
    where
        I: Send + 'static,
        Fut: Future<Output = (AktorOnTaskState<S>, O)> + Send + 'static,
    {
        request(
            handle.inner.clone(),
            operation,
            |lease, (factory, input)| Box::pin(factory(lease, input)),
            (factory, input),
            Theirs::default(),
        )
    }
}
impl<S: 'static, O> AktorOnTaskRequest<S, O> {
    pub fn push(mut self) -> AktorOnTaskReply<O> {
        if self.submission.push().is_err() {
            self.reply.status = ReplyStatus::Lost;
        }

        self.reply
    }
}
impl<S: 'static, O> PushRequest for AktorOnTaskRequest<S, O> {
    type Reply = AktorOnTaskReply<O>;

    fn push(self) -> Self::Reply {
        self.push()
    }
}
impl<S: 'static, O> Future for AktorOnTaskRequest<S, O> {
    type Output = O;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<O> {
        let this = self.get_mut();
        let listens = core::mem::take(&mut this.reply.listens);
        ready!(this.reply.wait.poll_submit(&mut this.submission, cx));

        this.reply.listens = listens;
        let output = ready!(Pin::new(&mut this.reply).poll(cx));

        this.submission.answered();
        Poll::Ready(output)
    }
}

#[must_use = "await the reply to receive the operation's result"]
pub struct AktorOnTaskReply<O> {
    answer: Arc<dyn Answer<O, ()>>,
    status: ReplyStatus,
    /// The answer already wakes whoever polls right now, so the first poll doesn't look for it.
    listens: bool,
    wait: Wait,
}
impl<O> AktorOnTaskReply<O> {
    pub fn try_take(&mut self) -> Option<O> {
        if self.status != ReplyStatus::Waiting {
            return None;
        }

        match self.answer.completion().try_take()? {
            Ok(output) => {
                self.status = ReplyStatus::Taken;
                Some(output)
            }
            Err(()) => {
                self.status = ReplyStatus::Lost;
                None
            }
        }
    }
}
impl<O> Future for AktorOnTaskReply<O> {
    type Output = O;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        match this.status {
            ReplyStatus::Taken => consumed(),
            ReplyStatus::Lost => return this.wait.lost(cx),
            ReplyStatus::Waiting => {}
        }

        let answer = match core::mem::take(&mut this.listens) {
            true => Poll::Pending,
            false => this.answer.completion().poll(cx.waker()),
        };
        match answer {
            Poll::Ready(Ok(value)) => {
                this.status = ReplyStatus::Taken;
                Poll::Ready(value)
            }
            Poll::Ready(Err(())) => {
                this.status = ReplyStatus::Lost;
                this.wait.lost(cx)
            }
            Poll::Pending => {
                #[cfg(aktor_threads)]
                if let Some((group, _)) = this.wait.runner.as_deref().and_then(Admission::runner)
                    && this.wait.dead.runner_closed(cx, group)
                {
                    // The actor could have answered and closed since we polled the packet.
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
impl<O> Drop for AktorOnTaskReply<O> {
    fn drop(&mut self) {
        if self.status == ReplyStatus::Waiting {
            self.answer.completion().abandon();
        }
    }
}

shows! {
    [S, I, O, Body: ?Sized] Prepared<S, I, O, Body> (request => call: request.operation.name);
    [S, O] AktorOnTaskRequest<S, O> (request => call: request.reply.wait.dead.call());
    [O] AktorOnTaskReply<O> (reply => call: reply.wait.dead.call());
}
