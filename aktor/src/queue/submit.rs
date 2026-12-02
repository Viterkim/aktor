use super::{Admission, HandleInner, mailbox};
use crate::message::consumed;
use core::{
    future::Future,
    pin::Pin,
    task::{Context, Poll},
};
use std::sync::Arc;

pub enum Submission<M> {
    Unsent {
        sender: Arc<HandleInner<M>>,
        message: M,
    },
    Waiting {
        message: M,
        admission: Reservation<M>,
    },
    Submitted,
    Closed,
    Consumed,
}

type Reservation<M> = Pin<
    Box<
        dyn Future<
                Output = Result<
                    (Arc<HandleInner<M>>, tokio::sync::OwnedSemaphorePermit),
                    tokio::sync::AcquireError,
                >,
            > + Send,
    >,
>;

impl<M: Send + 'static> Submission<M> {
    pub fn poll(&mut self, admission: &Admission, cx: &mut Context<'_>) -> Poll<bool> {
        let pending = core::mem::replace(self, Submission::Consumed);
        let (message, mut waiting) = match pending {
            Submission::Unsent { sender, message } => {
                #[cfg(feature = "tokio")]
                if core::pin::pin!(tokio::task::coop::consume_budget())
                    .poll(cx)
                    .is_pending()
                {
                    if admission.calls_closed() {
                        return self.submit(Err(message));
                    }
                    *self = Submission::Unsent { sender, message };
                    return Poll::Pending;
                }

                match sender.sender.try_reserve() {
                    Ok(permit) => {
                        return self.submit(admission.admit(
                            &sender.sender,
                            mailbox::Permit::Borrowed(permit),
                            message,
                        ));
                    }
                    Err(tokio::sync::TryAcquireError::Closed) => return self.submit(Err(message)),
                    Err(tokio::sync::TryAcquireError::NoPermits) => {}
                }

                if admission.calls_closed() {
                    return self.submit(Err(message));
                }

                let waiting: Reservation<M> = Box::pin(async move {
                    let permit = sender.sender.reserve().await?;
                    Ok((sender, permit))
                });
                (message, waiting)
            }
            Submission::Waiting { message, admission } => (message, admission),
            Submission::Submitted => {
                *self = Submission::Submitted;
                return Poll::Ready(true);
            }
            Submission::Closed => {
                *self = Submission::Closed;
                return Poll::Ready(false);
            }
            Submission::Consumed => consumed(),
        };

        match waiting.as_mut().poll(cx) {
            Poll::Ready(Ok((sender, permit))) => self.submit(admission.admit(
                &sender.sender,
                mailbox::Permit::Owned(permit),
                message,
            )),
            Poll::Ready(Err(_closed)) => {
                *self = Submission::Closed;
                Poll::Ready(false)
            }
            Poll::Pending => {
                *self = Submission::Waiting {
                    message,
                    admission: waiting,
                };
                Poll::Pending
            }
        }
    }

    fn submit(&mut self, result: Result<(), M>) -> Poll<bool> {
        match result {
            Ok(()) => {
                *self = Submission::Submitted;
                Poll::Ready(true)
            }
            Err(_refused) => {
                *self = Submission::Closed;
                Poll::Ready(false)
            }
        }
    }
}
