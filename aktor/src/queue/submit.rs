use super::{HandleInner, mailbox};
use crate::{message::consumed, serve::Mail};
use core::task::{Context, Poll};
use std::sync::Arc;

pub enum Submission<M: Mail> {
    Unsent {
        handle: Arc<HandleInner<M>>,
        message: M,
    },
    Submitted(mailbox::Queued<M>),
    Closed,
    Consumed,
}

#[cold]
pub fn refused<M: Mail>(handle: &HandleInner<M>, message: &M) {
    if let Some(owner) = handle.admission.owner.get() {
        owner.kill.late_call(&owner.name, message.operation());
    }
}

#[cold]
fn report_rejected_push<M: Mail>(handle: &HandleInner<M>, message: &M) {
    let Some(owner) = handle.admission.owner.get() else {
        return;
    };

    let operation = message.operation();
    if !owner.kill.late_call(&owner.name, operation) && !owner.kill.is_runner() {
        owner.kill.late_input(&owner.name, operation);
    }
}

#[cfg(aktor_tokio)]
fn proceed(cx: &mut Context<'_>) -> Poll<()> {
    let budget = core::task::ready!(tokio::task::coop::poll_proceed(cx));
    budget.made_progress();
    Poll::Ready(())
}
#[cfg(not(aktor_tokio))]
fn proceed(_: &mut Context<'_>) -> Poll<()> {
    Poll::Ready(())
}

impl<M: Mail + Send + 'static> Submission<M> {
    pub fn push(self) -> Result<(), M> {
        let Self::Unsent { handle, message } = self else {
            consumed()
        };

        handle
            .sender
            .push(message)
            .inspect_err(|message| report_rejected_push(&handle, message))
    }

    #[inline]
    pub fn poll(&mut self, cx: &mut Context<'_>, refused: fn(&HandleInner<M>, &M)) -> Poll<bool> {
        match self {
            Self::Submitted(_) => Poll::Ready(true),
            Self::Closed => Poll::Ready(false),
            Self::Consumed => consumed(),
            Self::Unsent { handle, message } if proceed(cx).is_pending() => {
                if !handle.admission.is_closed() {
                    return Poll::Pending;
                }

                refused(handle, message);
                self.closed()
            }
            Self::Unsent { .. } => self.submit(refused),
        }
    }

    #[inline(never)]
    fn submit(&mut self, refused: fn(&HandleInner<M>, &M)) -> Poll<bool> {
        let Self::Unsent { handle, message } = core::mem::replace(self, Self::Consumed) else {
            consumed()
        };

        match mailbox::Sender::send(handle, message) {
            Ok(queued) => {
                *self = Self::Submitted(queued);
                Poll::Ready(true)
            }
            Err((handle, message)) => {
                refused(&handle, &message);
                self.closed()
            }
        }
    }

    fn closed(&mut self) -> Poll<bool> {
        *self = Self::Closed;
        Poll::Ready(false)
    }

    pub fn answered(&mut self) {
        if let Self::Submitted(queued) = self {
            queued.answered();
        }
        *self = Self::Consumed;
    }
}
