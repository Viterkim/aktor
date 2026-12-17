use super::super::*;
use crate::turn::ReplyStatus;

impl<O> AktorReply<O> {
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
    pub async fn forward(mut self) -> Result<O, crate::message::ForwardError> {
        let Some(answer) = &self.answer else {
            return Err(self.admission.refused_call());
        };

        let result = core::future::poll_fn(|cx| answer.poll(cx)).await;
        self.status = ReplyStatus::Taken;

        result.map_err(crate::queue::forward)
    }

    pub fn timeout(&mut self, duration: core::time::Duration) -> crate::AktorTimeout<&mut Self> {
        crate::AktorTimeout::queued(self, duration)
    }
}
impl<O> Future for AktorReply<O> {
    type Output = O;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        match this.status {
            ReplyStatus::Waiting => {}
            ReplyStatus::Lost => return this.lost(cx),
            ReplyStatus::Taken => consumed(),
        }

        let Some(answer) = &this.answer else {
            return this.lost(cx);
        };

        match answer.poll(cx) {
            Poll::Ready(Ok(value)) => {
                this.status = ReplyStatus::Taken;
                Poll::Ready(value)
            }
            Poll::Ready(Err(_)) => {
                this.status = ReplyStatus::Lost;
                this.lost(cx)
            }
            Poll::Pending => {
                if let Some((group, _)) = this.admission.runner()
                    && this.dead.runner_closed(cx, group)
                {
                    // The owner could have answered and closed since we polled the packet.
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
impl<O> Drop for AktorReply<O> {
    fn drop(&mut self) {
        if self.status == ReplyStatus::Waiting
            && let Some(answer) = &self.answer
        {
            answer.abandon();
        }
    }
}
