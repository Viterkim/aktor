use super::super::*;
use crate::request::PushRequest;
use core::task::ready;

impl<S: 'static, O> AktorRequest<S, O> {
    pub fn timeout(self, duration: core::time::Duration) -> crate::AktorTimeout<Self> {
        crate::AktorTimeout::queued(self, duration)
    }

    #[cfg(all(feature = "remote", unix, not(target_family = "wasm")))]
    pub async fn forward(mut self) -> Result<AktorReply<O>, crate::message::ForwardError> {
        if core::future::poll_fn(|cx| self.poll_submit(cx, true)).await {
            Ok(self.reply)
        } else {
            Err(self.reply.admission.refused_call())
        }
    }

    pub fn send(self) -> RequestSend<S, O> {
        RequestSend(Some(self))
    }

    /// Panics if you've already polled the request.
    pub fn push(mut self) -> AktorReply<O> {
        if let Err(mut refused) = self.prepare(true).push() {
            // Dropping the message with reply set would report a discarded call even though we never queued it.
            refused.reply = false;
            self.reply.answer = None;
        }

        self.reply
    }

    fn prepare(&mut self, reply: bool) -> Submission<Message> {
        let RequestState::Fresh {
            sender,
            operation,
            packet,
        } = core::mem::replace(&mut self.state, RequestState::Active(Submission::Consumed))
        else {
            consumed()
        };

        if reply {
            self.reply.answer = Some(packet.clone());
        }

        Submission::Unsent {
            sender,
            message: Message {
                operation,
                job: packet,
                finished: false,
                reply,
            },
        }
    }

    fn poll_submit(&mut self, cx: &mut Context<'_>, reply: bool) -> Poll<bool> {
        if let RequestState::Fresh { .. } = self.state {
            self.state = RequestState::Active(self.prepare(reply));
        }

        let RequestState::Active(submission) = &mut self.state else {
            consumed()
        };
        match submission.poll(cx) {
            Poll::Ready(admitted) => Poll::Ready(admitted),
            Poll::Pending => self.reply.waiting(cx),
        }
    }
}
impl<S: 'static, O> PushRequest for AktorRequest<S, O> {
    type Reply = AktorReply<O>;

    fn push(self) -> Self::Reply {
        self.push()
    }
}
impl<S: 'static, O> Future for AktorRequest<S, O> {
    type Output = O;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();

        if !ready!(this.poll_submit(cx, true)) {
            return this.reply.lost(cx);
        }

        let output = ready!(Pin::new(&mut this.reply).poll(cx));

        this.state = RequestState::Active(Submission::Consumed);
        Poll::Ready(output)
    }
}
impl<S: 'static> AktorRequest<S, ()> {
    pub fn cast(self) -> RequestCast<S> {
        RequestCast(Some(self))
    }
}

#[must_use = "futures do nothing unless you `.await` or poll them"]
pub struct RequestSend<S, O>(Option<AktorRequest<S, O>>);
impl<S, O> Unpin for RequestSend<S, O> {}
impl<S: 'static, O> Future for RequestSend<S, O> {
    type Output = AktorReply<O>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let Some(request) = &mut this.0 else {
            consumed();
        };

        if !ready!(request.poll_submit(cx, true)) {
            return request.reply.lost(cx);
        }

        let request = this.0.take().unwrap_or_else(|| consumed());
        Poll::Ready(request.reply)
    }
}

#[must_use = "futures do nothing unless you `.await` or poll them"]
pub struct RequestCast<S>(Option<AktorRequest<S, ()>>);
impl<S> Unpin for RequestCast<S> {}
impl<S: 'static> Future for RequestCast<S> {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let request = &mut self.get_mut().0;
        let active = request.as_mut().unwrap_or_else(|| consumed());
        if !ready!(active.poll_submit(cx, false)) {
            return active.reply.lost(cx);
        }

        drop(request.take());
        Poll::Ready(())
    }
}
