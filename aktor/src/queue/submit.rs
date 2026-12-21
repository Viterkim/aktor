use super::{HandleInner, mailbox};
use crate::{message::consumed, serve::Mail};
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

#[cold]
pub fn refused<M: Mail>(sender: &HandleInner<M>, message: &M) {
    if let Some(owner) = sender.admission.owner.get() {
        owner.kill.late_call(&owner.name, message.operation());
    }
}

impl<M: Mail + Send + 'static> Submission<M> {
    pub fn push(self) -> Result<(), M> {
        let Self::Unsent { sender, message } = self else {
            consumed()
        };

        sender
            .admission
            .push(&sender.sender, message)
            .inspect_err(|message| refused(&sender, message))
    }

    pub fn poll(&mut self, cx: &mut Context<'_>, refused: fn(&HandleInner<M>, &M)) -> Poll<bool> {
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
                if let Submission::Unsent { sender, message } = self
                    && sender.admission.is_closed()
                {
                    refused(sender, message);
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
                Ok(None) => return self.submitted(true),
                Ok(Some(waiting)) => *self = Submission::Waiting(waiting),
                Err((sender, message)) => {
                    refused(&sender, &message);
                    return self.submitted(false);
                }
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
