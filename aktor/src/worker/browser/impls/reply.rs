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

    pub(in crate::worker::browser) fn poll_outcome(&mut self, cx: &mut Context<'_>) -> Poll<O> {
        match self.status {
            ReplyStatus::Waiting => {}
            ReplyStatus::Lost => return self.lost(cx),
            ReplyStatus::Taken => crate::message::consumed(),
        }

        let Some((_, response)) = &mut self.response else {
            return self.lost(cx);
        };

        match Pin::new(response).poll(cx) {
            Poll::Ready(Ok(value)) => {
                self.status = ReplyStatus::Taken;
                Poll::Ready(value)
            }
            Poll::Ready(Err(_)) => {
                self.status = ReplyStatus::Lost;
                self.lost(cx)
            }
            Poll::Pending => {
                if let Some((group, _)) = &self.runner
                    && self.dead.runner_closed(cx, group)
                {
                    return match self.try_take() {
                        Some(value) => Poll::Ready(value),
                        None => self.lost(cx),
                    };
                }

                Poll::Pending
            }
        }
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

    pub fn timeout(&mut self, duration: core::time::Duration) -> crate::AktorTimeout<&mut Self> {
        crate::AktorTimeout::browser(self, duration)
    }
}
impl<O> AktorWorkerReply<O> {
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

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        self.get_mut().poll_outcome(context)
    }
}
