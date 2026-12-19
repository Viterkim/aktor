use super::super::*;
use crate::request::PushRequest;
use core::{
    mem,
    pin::Pin,
    task::{Context, Poll, ready},
};

impl Inner {
    async fn reserve(
        self: Rc<Self>,
        size: usize,
    ) -> Result<(OwnedSemaphorePermit, OwnedSemaphorePermit), WireFailure> {
        let ready = matches!(*self.ready.borrow(), Some(Ok(())));
        if !ready && let Err(failure) = observe(self.ready.subscribe()).await {
            return Err(failure.error);
        }

        let closed = || WorkerError::new(WorkerCause::Closed);
        let count = match self.count.clone().acquire_owned().await.er(closed) {
            Ok(count) => count,
            Err(error) => return Err(WireFailure::from_tree(error)),
        };

        let bytes = self
            .bytes
            .clone()
            .acquire_many_owned(size as u32)
            .await
            .er(closed);

        match bytes {
            Ok(bytes) => Ok((count, bytes)),
            Err(error) => Err(WireFailure::from_tree(error)),
        }
    }
}

#[derive(Er)]
enum AdmitErr {
    Closed,
    IdExhausted,
    NoInput,
}
impl AdmitErr {
    fn worker_error(&self) -> WorkerError {
        WorkerError::new(match self {
            Self::Closed => WorkerCause::Closed,
            Self::IdExhausted | Self::NoInput => WorkerCause::Protocol,
        })
    }
}
impl<S, I, O: 'static, Role> AktorWorkerRequest<S, I, O, Role> {
    fn encode(&mut self, max_bytes: usize) -> ErResult<usize, WorkerError> {
        let input = self
            .input
            .take()
            .er(AdmitErr::no_input)
            .er_with(AdmitErr::worker_error)?;
        let encoded = crate::worker::wire::codec((self.encoder)(&input), || {
            WorkerError::new(WorkerCause::Codec)
        })?;
        let bytes = encoded.len().saturating_add(self.operation.name.len());
        self.encoded = Some(encoded);

        Ok(bytes.min(max_bytes))
    }

    fn submit(
        &mut self,
        permits: Option<(OwnedSemaphorePermit, OwnedSemaphorePermit)>,
        wants_reply: bool,
    ) -> ErResult<(), AdmitErr> {
        let inner = self
            .sender
            .as_ref()
            .unwrap_or_else(|| crate::message::consumed());
        if inner.closed.get() {
            er_bail!(AdmitErr::Closed);
        }

        let id = inner.next.get();
        inner
            .next
            .set(id.checked_add(1).er(AdmitErr::id_exhausted)?);

        let input = self.encoded.take().er(AdmitErr::no_input)?;
        let answer = wants_reply.then(|| {
            let (answer, response) = oneshot::channel();
            let decoder = self.decoder;
            let answer: Answer = Box::new(move |output, record| {
                if answer.is_closed() {
                    return output.err().map(record);
                }

                match output.and_then(|bytes| decoder(&bytes)) {
                    Ok(value) => {
                        let _ = answer.send(value);
                        None
                    }
                    Err(error) => Some(record(error)),
                }
            });

            self.reply = Some(AktorWorkerReply {
                response: Some((id, response)),
                inner: Rc::downgrade(inner),
                runner: self.runner.take(),
                status: crate::turn::ReplyStatus::Waiting,
                dead: mem::take(&mut self.dead),
            });

            answer
        });

        inner.outstanding.borrow_mut().insert(
            id,
            Work {
                operation: self.operation,
                answer,
                input: Some(Incoming::Call {
                    id,
                    operation: self.operation.name.into(),
                    input,
                }),
                service: None,
                _permits: permits,
            },
        );

        inner.queue.borrow_mut().push_back(id);
        inner.pump();

        Ok(())
    }

    fn lost<T>(&mut self, cx: &mut Context<'_>) -> Poll<T> {
        let runner = self.runner.as_ref().map(|(group, name)| (group, &**name));
        self.dead.pending_in_group(cx, runner)
    }

    fn poll_checked(&mut self, cx: &mut Context<'_>, wants_reply: bool) -> Poll<()> {
        if self.stopped {
            return self.lost(cx);
        }

        match ready!(self.poll_submit(cx, wants_reply)) {
            Ok(()) => {
                self.sender = None;
                Poll::Ready(())
            }
            Err(error) => {
                self.reject(error);
                self.lost(cx)
            }
        }
    }

    fn reject(&mut self, mut error: WireFailure) {
        let inner = self
            .sender
            .take()
            .unwrap_or_else(|| crate::message::consumed());

        if error.failure_id.is_none() && error.error.cause != WorkerCause::Closed {
            let id = inner.record_at(self.operation.phase(), &error);
            error.failure_id = Some(id);
            inner.remember_failure(error);
        }

        self.stopped = true;
        self.input = None;
        self.encoded = None;
        self.admission = None;
    }

    fn poll_submit(
        &mut self,
        cx: &mut Context<'_>,
        wants_reply: bool,
    ) -> Poll<Result<(), WireFailure>> {
        if let Some(reply) = &self.reply {
            if reply.status == crate::turn::ReplyStatus::Taken {
                crate::message::consumed();
            }
            return Poll::Ready(Ok(()));
        }

        let sender = self
            .sender
            .as_ref()
            .unwrap_or_else(|| crate::message::consumed());
        if sender.closed.get()
            || self
                .runner
                .as_ref()
                .is_some_and(|(group, _)| self.dead.runner_closed(cx, group))
        {
            if self.input.is_some() {
                sender.group.late_call(&sender.name, self.operation);
            }
            return Poll::Ready(Err(WireFailure::new(WorkerCause::Closed)));
        }

        if self.admission.is_none() {
            let inner = sender.clone();
            let size = match self.encode(inner.options.max_outstanding_bytes) {
                Ok(size) => size,
                Err(error) => return Poll::Ready(Err(WireFailure::from_tree(error))),
            };

            self.admission = Some(Box::pin(inner.reserve(size)));
        }

        let Some(admission) = &mut self.admission else {
            return Poll::Pending;
        };

        match admission.as_mut().poll(cx) {
            Poll::Ready(Ok(permits)) => {
                self.admission = None;
                let submitted = self
                    .submit(Some(permits), wants_reply)
                    .er_with(AdmitErr::worker_error);
                Poll::Ready(match submitted {
                    Ok(()) => Ok(()),
                    Err(error) => Err(WireFailure::from_tree(error)),
                })
            }
            Poll::Ready(Err(error)) => {
                self.admission = None;
                Poll::Ready(Err(error))
            }
            Poll::Pending => Poll::Pending,
        }
    }

    pub fn timeout(self, duration: core::time::Duration) -> crate::AktorTimeout<Self> {
        crate::AktorTimeout::browser(self, duration)
    }

    pub fn send(self) -> WorkerRequestSend<S, I, O, Role> {
        WorkerRequestSend(self)
    }

    pub fn push(mut self) -> AktorWorkerReply<O> {
        if self.input.is_none() {
            crate::message::consumed();
        }

        let inner = self
            .sender
            .as_ref()
            .unwrap_or_else(|| crate::message::consumed());
        if inner.closed.get() {
            inner.group.late_call(&inner.name, self.operation);
        } else {
            let result = self
                .encode(inner.options.max_outstanding_bytes)
                .and_then(|_| self.submit(None, true).er_with(AdmitErr::worker_error));

            match result {
                Ok(()) => {
                    return self
                        .reply
                        .take()
                        .unwrap_or_else(|| crate::message::consumed());
                }
                Err(error) => self.reject(WireFailure::from_tree(error)),
            }
        }

        AktorWorkerReply {
            response: None,
            inner: Weak::new(),
            runner: self.runner,
            status: crate::turn::ReplyStatus::Waiting,
            dead: self.dead,
        }
    }
}
impl<S, I, O, Role> Unpin for AktorWorkerRequest<S, I, O, Role> {}
impl<S, I, O: 'static, Role> PushRequest for AktorWorkerRequest<S, I, O, Role> {
    type Reply = AktorWorkerReply<O>;

    fn push(self) -> Self::Reply {
        self.push()
    }
}
impl<S, I, O: 'static, Role> Future for AktorWorkerRequest<S, I, O, Role> {
    type Output = O;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();

        ready!(this.poll_checked(cx, true));

        match this.reply.as_mut() {
            Some(reply) => Pin::new(reply).poll(cx),
            None => Poll::Pending,
        }
    }
}
impl<S, I, Role> AktorWorkerRequest<S, I, (), Role> {
    pub fn cast(self) -> WorkerRequestCast<S, I, Role> {
        WorkerRequestCast(self)
    }
}

#[must_use = "futures do nothing unless you `.await` or poll them"]
pub struct WorkerRequestSend<S, I, O, Role = ()>(AktorWorkerRequest<S, I, O, Role>);
impl<S, I, O, Role> Unpin for WorkerRequestSend<S, I, O, Role> {}
impl<S, I, O: 'static, Role> Future for WorkerRequestSend<S, I, O, Role> {
    type Output = AktorWorkerReply<O>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let request = &mut self.get_mut().0;
        ready!(request.poll_checked(cx, true));

        let reply = request
            .reply
            .take()
            .unwrap_or_else(|| crate::message::consumed());
        Poll::Ready(reply)
    }
}

#[must_use = "futures do nothing unless you `.await` or poll them"]
pub struct WorkerRequestCast<S, I, Role = ()>(AktorWorkerRequest<S, I, (), Role>);
impl<S, I, Role> Unpin for WorkerRequestCast<S, I, Role> {}
impl<S, I, Role> Future for WorkerRequestCast<S, I, Role> {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let request = &mut self.get_mut().0;
        ready!(request.poll_checked(cx, false));

        drop(request.reply.take());
        Poll::Ready(())
    }
}
