use super::{HandleInner, mailbox};
use crate::message::consumed;
use core::task::{Context, Poll};
use std::sync::Arc;

pub enum Submission<M> {
    Unsent {
        sender: Arc<HandleInner<M>>,
        message: M,
    },
    Waiting(mailbox::Waiting<M>),
    Submitted,
    Closed,
    Consumed,
}

impl<M: Send + 'static> Submission<M> {
    pub fn push(self) -> Result<(), M> {
        let Self::Unsent { sender, message } = self else {
            consumed()
        };

        sender.admission.push(&sender.sender, message)
    }

    pub fn poll(&mut self, cx: &mut Context<'_>) -> Poll<bool> {
        let first = match self {
            Submission::Submitted => return Poll::Ready(true),
            Submission::Closed => return Poll::Ready(false),
            Submission::Consumed => consumed(),
            Submission::Waiting(waiting) if waiting.is_closed() => return self.submitted(false),
            Submission::Waiting(_) => false,
            Submission::Unsent { .. } => true,
        };

        #[cfg(feature = "tokio")]
        let budget = match tokio::task::coop::poll_proceed(cx) {
            Poll::Ready(budget) => budget,
            Poll::Pending => {
                if let Submission::Unsent { sender, .. } = self
                    && sender.admission.is_closed()
                {
                    return self.submitted(false);
                }

                return Poll::Pending;
            }
        };

        if first {
            let Submission::Unsent { sender, message } =
                core::mem::replace(self, Submission::Consumed)
            else {
                consumed()
            };

            #[cfg(feature = "tokio")]
            budget.made_progress();

            match mailbox::Sender::send(sender, message) {
                Ok(sent) => return self.submitted(sent),
                Err(waiting) => *self = Submission::Waiting(waiting),
            }
        }

        let Submission::Waiting(waiting) = self else {
            consumed()
        };
        let sent = core::task::ready!(waiting.poll(cx, first));

        #[cfg(feature = "tokio")]
        budget.made_progress();
        self.submitted(sent)
    }

    fn submitted(&mut self, sent: bool) -> Poll<bool> {
        *self = if sent {
            Submission::Submitted
        } else {
            Submission::Closed
        };
        Poll::Ready(sent)
    }
}
