use super::super::*;
use crate::waker;
use core::{
    pin::Pin,
    task::{Context, Poll},
};
use tokio::sync::oneshot::error::TryRecvError;

impl<O> AktorWebWorkerReply<O> {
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
            Err(TryRecvError::Empty) => None,
            Err(TryRecvError::Closed) => {
                self.status = ReplyStatus::Lost;
                None
            }
        }
    }
}
impl<O> Drop for AktorWebWorkerReply<O> {
    fn drop(&mut self) {
        if self.status != ReplyStatus::Taken
            && let Some((id, _)) = &self.response
            && let Some(inner) = self.inner.upgrade()
        {
            inner.abandon_reply(*id);
        }
    }
}
impl<O> Future for AktorWebWorkerReply<O> {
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

        let group = this.inner.upgrade().map(|inner| inner.group.clone());
        let guarded = waker::guarded_waker(cx, move |payload| match &group {
            Some(group) => group.driver_panicked(payload),
            None => waker::report_waker_panic(payload),
        });
        match Pin::new(response).poll(&mut Context::from_waker(&guarded)) {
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

shows! {
    [O] AktorWebWorkerReply<O> (reply => call: reply.dead.call());
}
