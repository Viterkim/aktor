use super::super::*;
use crate::{
    call::{PushRequest, Request, Start, Unsent},
    queue::{HandleInner, submit::refused},
};
use core::task::ready;

impl<S: 'static, O> AktorRequest<S, O> {
    #[cfg(aktor_remote)]
    pub async fn admitted(mut self) -> Result<Self, crate::message::ForwardError> {
        if core::future::poll_fn(|cx| self.poll_submit(cx, |_, _| {})).await {
            Ok(self)
        } else {
            Err(self.reply.admission.refused_call())
        }
    }

    #[cfg(aktor_remote)]
    pub async fn forward(mut self) -> Result<O, crate::message::ForwardError> {
        let answer = self.reply.forward().await;

        self.submission.answered();
        answer
    }

    /// Panics if you've already polled the request.
    pub fn push(mut self) -> AktorReply<O> {
        if let Err(mut refused) = self.submission.push() {
            // Dropping the message with `reply` set would report a discarded call, and this one was never queued.
            refused.reply = false;
            self.reply.answer = None;
        }

        self.reply
    }

    fn poll_submit(
        &mut self,
        cx: &mut Context<'_>,
        refused: fn(&HandleInner<Message>, &Message),
    ) -> Poll<bool> {
        match self.submission.poll(cx, refused) {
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
impl<S, O> Request for AktorRequest<S, O> {
    type Call<T, Input> = Unsent<T, Input, Self>;
    type Sent = Self;
    type Body = ();
}
impl<S: 'static, O> Start for AktorRequest<S, O> {
    fn start(self) -> Self {
        self
    }
}
impl<S: 'static, O> Future for AktorRequest<S, O> {
    type Output = O;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();

        if !ready!(this.poll_submit(cx, refused)) {
            return this.reply.lost(cx);
        }

        let output = ready!(Pin::new(&mut this.reply).poll(cx));

        this.submission.answered();
        Poll::Ready(output)
    }
}

shows! {
    [S, O] AktorRequest<S, O> (request => call: request.reply.dead.call());
}
