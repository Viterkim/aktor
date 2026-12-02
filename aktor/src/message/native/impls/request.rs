use super::super::*;
use core::task::ready;

impl<S: 'static, O> Request<S, O> {
    pub fn timeout(self, duration: core::time::Duration) -> crate::AktorTimeout<Self> {
        crate::AktorTimeout::queued(self, duration)
    }

    #[cfg(all(feature = "remote", unix, not(target_family = "wasm")))]
    /// Admit a request on behalf of a Unix remote peer.
    pub async fn forward(mut self) -> Result<Reply<O>, crate::message::ForwardError> {
        if core::future::poll_fn(|cx| self.poll_submit(cx, true)).await {
            Ok(self.reply)
        } else {
            Err(self.reply.admission.refused_call())
        }
    }

    pub fn send(self) -> RequestSend<S, O> {
        RequestSend(Some(self))
    }

    fn poll_submit(&mut self, cx: &mut Context<'_>, reply: bool) -> Poll<bool> {
        if let RequestState::Fresh { .. } = self.state {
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

            self.state = RequestState::Active(Submission::Unsent {
                sender,
                message: Message {
                    operation,
                    job: packet,
                    finished: false,
                    reply,
                },
            });
        }

        let RequestState::Active(submission) = &mut self.state else {
            consumed()
        };
        match submission.poll(&self.reply.admission, cx) {
            Poll::Ready(admitted) => Poll::Ready(admitted),
            Poll::Pending => self.reply.waiting(cx),
        }
    }
}
impl<S: 'static, O> Future for Request<S, O> {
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
impl<S: 'static> Request<S, ()> {
    /// Submit without waiting for completion.
    pub fn cast(self) -> RequestCast<S> {
        RequestCast(Some(self))
    }
}

#[must_use = "futures do nothing unless you `.await` or poll them"]
pub struct RequestSend<S, O>(Option<Request<S, O>>);
impl<S, O> Unpin for RequestSend<S, O> {}
impl<S: 'static, O> Future for RequestSend<S, O> {
    type Output = Reply<O>;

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
pub struct RequestCast<S>(Option<Request<S, ()>>);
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
