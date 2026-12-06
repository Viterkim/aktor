use super::super::*;
use core::{
    pin::Pin,
    task::{Context, Poll, ready},
};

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
impl<S, I, O: 'static, Role> WorkerRequest<S, I, O, Role> {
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
        count: OwnedSemaphorePermit,
        bytes: OwnedSemaphorePermit,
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
                        // The caller can drop its reply while the worker is answering.
                        let _ = answer.send(value);
                        None
                    }
                    Err(error) => Some(record(error)),
                }
            });

            self.reply = Some(WorkerReply {
                response,
                inner: Rc::downgrade(inner),
                runner: self.runner.clone(),
                id,
                status: crate::turn::ReplyStatus::Waiting,
                dead: Default::default(),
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
                _count: Some(count),
                _bytes: Some(bytes),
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

        let result = ready!(self.poll_submit(cx, wants_reply));
        let sender = self.sender.take();
        let Err(mut error) = result else {
            return Poll::Ready(());
        };
        let inner = sender.unwrap_or_else(|| crate::message::consumed());

        if error.failure_id.is_none() && error.error.cause != WorkerCause::Closed {
            let id = inner.record_at(self.operation.phase(), &error);
            error.failure_id = Some(id);
            inner.reject_recorded(error.clone());
        }

        self.stopped = true;
        self.input = None;
        self.encoded = None;
        self.admission = None;
        self.lost(cx)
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
            return Poll::Ready(Err(WireFailure::new(WorkerCause::Closed)));
        }

        if self.admission.is_none() {
            let inner = sender.clone();
            let size = match self.encode(inner.options.max_outstanding_bytes) {
                Ok(size) => size,
                Err(error) => return Poll::Ready(Err(WireFailure::from_tree(error))),
            };

            self.admission = Some(Box::pin(async move {
                if let Err(failure) = observe(inner.ready.subscribe()).await {
                    return Err(failure.error);
                }

                let closed = || WorkerError::new(WorkerCause::Closed);
                let count = match inner.count.clone().acquire_owned().await.er(closed) {
                    Ok(count) => count,
                    Err(error) => return Err(WireFailure::from_tree(error)),
                };

                let bytes = inner
                    .bytes
                    .clone()
                    .acquire_many_owned(size as u32)
                    .await
                    .er(closed);

                match bytes {
                    Ok(bytes) => Ok((count, bytes)),
                    Err(error) => Err(WireFailure::from_tree(error)),
                }
            }));
        }

        let Some(admission) = &mut self.admission else {
            return Poll::Pending;
        };

        match admission.as_mut().poll(cx) {
            Poll::Ready(Ok((count, bytes))) => {
                self.admission = None;
                let submitted = self
                    .submit(count, bytes, wants_reply)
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
}
impl<S, I, O, Role> Unpin for WorkerRequest<S, I, O, Role> {}
impl<S, I, O: 'static, Role> Future for WorkerRequest<S, I, O, Role> {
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
impl<S, I, Role> WorkerRequest<S, I, (), Role> {
    pub fn cast(self) -> WorkerRequestCast<S, I, Role> {
        WorkerRequestCast(self)
    }
}

#[must_use = "futures do nothing unless you `.await` or poll them"]
pub struct WorkerRequestSend<S, I, O, Role = ()>(WorkerRequest<S, I, O, Role>);
impl<S, I, O, Role> Unpin for WorkerRequestSend<S, I, O, Role> {}
impl<S, I, O: 'static, Role> Future for WorkerRequestSend<S, I, O, Role> {
    type Output = WorkerReply<O>;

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
pub struct WorkerRequestCast<S, I, Role = ()>(WorkerRequest<S, I, (), Role>);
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
