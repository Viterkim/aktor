use super::super::*;
use crate::turn::ReplyStatus;

impl<O> Reply<O> {
    pub fn lost<T>(&mut self, cx: &mut Context<'_>) -> Poll<T> {
        self.dead.pending_in_group(cx, self.admission.runner())
    }

    pub fn waiting<T>(&mut self, cx: &mut Context<'_>) -> Poll<T> {
        self.dead.waiting_in_group(cx, self.admission.runner())
    }

    pub fn try_take(&mut self) -> Option<O> {
        if self.status != ReplyStatus::Waiting {
            return None;
        }

        let result = self.answer.as_ref()?.try_take()?;
        match result {
            Ok(value) => {
                self.status = ReplyStatus::Taken;
                Some(value)
            }
            Err(_) => {
                self.status = ReplyStatus::Lost;
                None
            }
        }
    }

    #[cfg(all(feature = "remote", unix, not(target_family = "wasm")))]
    /// Receive the outcome that the Unix server sends to its peer.
    pub async fn forward(mut self) -> Result<O, crate::message::ForwardError> {
        let result =
            core::future::poll_fn(|cx| self.answer.as_ref().unwrap_or_else(|| consumed()).poll(cx))
                .await;
        self.status = ReplyStatus::Taken;

        result.map_err(crate::queue::forward)
    }

    pub fn timeout(&mut self, duration: core::time::Duration) -> crate::AktorTimeout<&mut Self> {
        crate::AktorTimeout::queued(self, duration)
    }
}
impl<O> Future for Reply<O> {
    type Output = O;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        match self.status {
            ReplyStatus::Waiting => {}
            ReplyStatus::Lost => return self.lost(cx),
            ReplyStatus::Taken => consumed(),
        }

        let output = match self.answer.as_ref().unwrap_or_else(|| consumed()).poll(cx) {
            Poll::Ready(output) => output,
            Poll::Pending => return self.waiting(cx),
        };
        match output {
            Ok(value) => {
                self.status = ReplyStatus::Taken;
                Poll::Ready(value)
            }
            Err(_) => {
                self.status = ReplyStatus::Lost;
                self.lost(cx)
            }
        }
    }
}
impl<O> Drop for Reply<O> {
    fn drop(&mut self) {
        if self.status == ReplyStatus::Waiting
            && let Some(answer) = &self.answer
        {
            answer.abandon();
        }
    }
}
