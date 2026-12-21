use super::super::*;
use crate::turn::ReplyStatus;
use core::{
    pin::Pin,
    task::{Context, Poll},
};

impl<O> AktorWorkerReply<O> {
    fn lost(&mut self, cx: &mut Context<'_>) -> Poll<O> {
        let runner = self.runner.as_ref().map(|(group, name)| (group, &**name));
        self.dead.pending_in_group(cx, runner)
    }

    pub fn try_take(&mut self) -> Option<O> {
        if self.status != ReplyStatus::Waiting {
            return None;
        }
        let (_, response) = self.response.as_mut()?;
        match response.try_recv() {
            Ok(value) => {
                self.status = ReplyStatus::Taken;
                Some(value)
            }
            Err(oneshot::error::TryRecvError::Empty) => None,
            Err(oneshot::error::TryRecvError::Closed) => {
                self.status = ReplyStatus::Lost;
                None
            }
        }
    }

    fn abandon(&self) {
        if let Some((id, _)) = &self.response
            && let Some(inner) = self.inner.upgrade()
        {
            let answer = inner
                .outstanding
                .borrow_mut()
                .get_mut(id)
                .and_then(|work| work.answer.take());

            drop(answer);
        }
    }
}
impl<O> Drop for AktorWorkerReply<O> {
    fn drop(&mut self) {
        if self.status != ReplyStatus::Taken {
            self.abandon();
        }
    }
}
impl<O> Future for AktorWorkerReply<O> {
    type Output = O;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<O> {
        let this = self.get_mut();
        match this.status {
            ReplyStatus::Waiting => {}
            ReplyStatus::Lost => return this.lost(cx),
            ReplyStatus::Taken => crate::message::consumed(),
        }

        let Some((_, response)) = &mut this.response else {
            return this.lost(cx);
        };

        match Pin::new(response).poll(cx) {
            Poll::Ready(Ok(value)) => {
                this.status = ReplyStatus::Taken;
                Poll::Ready(value)
            }
            Poll::Ready(Err(_)) => {
                this.status = ReplyStatus::Lost;
                this.lost(cx)
            }
            Poll::Pending => {
                if let Some((group, _)) = &this.runner
                    && this.dead.runner_closed(cx, group)
                {
                    return match this.try_take() {
                        Some(value) => Poll::Ready(value),
                        None => this.lost(cx),
                    };
                }

                Poll::Pending
            }
        }
    }
}
