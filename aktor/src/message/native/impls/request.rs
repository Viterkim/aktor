use super::super::*;
use crate::{
    call::PushRequest,
    queue::{HandleInner, submit::refused},
};
use core::task::ready;

impl<S: 'static, O> AktorRequest<S, O> {
    #[cfg(all(feature = "remote", unix, not(target_family = "wasm")))]
    pub async fn forward(mut self) -> Result<AktorReply<O>, crate::message::ForwardError> {
        if core::future::poll_fn(|cx| self.poll_submit(cx, |_, _| {})).await {
            Ok(self.reply)
        } else {
            Err(self.reply.admission.refused_call())
        }
    }

    /// Panics if you've already polled the request.
    pub fn push(mut self) -> AktorReply<O> {
        if let Err(mut refused) = self.submission.push() {
            // Dropping the message with reply set would report a discarded call even though we never queued it.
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
impl<S: 'static, O> Future for AktorRequest<S, O> {
    type Output = O;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();

        if !ready!(this.poll_submit(cx, refused)) {
            return this.reply.lost(cx);
        }

        let output = ready!(Pin::new(&mut this.reply).poll(cx));

        this.submission = Submission::Consumed;
        Poll::Ready(output)
    }
}
