use super::*;
use crate::latest::{SendLatest, Session, WorkerSession};
pub use crate::setup::runner::AktorLatestResults;
use core::{
    future::poll_fn,
    ops::AsyncFnOnce,
    pin::Pin,
    task::{Context, Poll, Waker},
};
use futures_util::Stream;

pub struct AktorWorkerLatestSender<I> {
    input: Rc<dyn Input<I>>,
}
impl<I> Clone for AktorWorkerLatestSender<I> {
    fn clone(&self) -> Self {
        self.input.clone_sender();
        Self {
            input: self.input.clone(),
        }
    }
}
impl<I> Drop for AktorWorkerLatestSender<I> {
    fn drop(&mut self) {
        self.input.close_sender();
    }
}
impl<I> SendLatest<I> for AktorWorkerLatestSender<I> {
    fn send(&self, input: I) {
        self.input.send(input);
    }
}

pub struct WorkerResults<O> {
    stopped: bool,
    dead: crate::turn::DeadCall,
    output: Rc<dyn Output<O>>,
}

enum SessionOutput<O> {
    Value(O),
    Closed,
    Lost,
}

impl<O> WorkerResults<O> {
    pub async fn next(&mut self) -> Option<O> {
        let mut dead = self.dead.fresh();
        poll_fn(|cx| Self::poll_value(&*self.output, &mut self.stopped, cx, &mut dead)).await
    }

    fn poll_value(
        output: &dyn Output<O>,
        stopped: &mut bool,
        cx: &mut Context<'_>,
        dead: &mut crate::turn::DeadCall,
    ) -> Poll<Option<O>> {
        let inner = output.inner();
        let lost = |dead: &mut crate::turn::DeadCall, cx: &mut Context<'_>| {
            let runner = inner.runner.then_some((&inner.group, &*inner.name));
            dead.pending_in_group(cx, runner)
        };
        if *stopped {
            return lost(dead, cx);
        }

        let runner_closed = inner.runner && dead.runner_closed(cx, &inner.group);
        match output.poll(cx) {
            Poll::Ready(SessionOutput::Value(value)) => Poll::Ready(Some(value)),
            Poll::Ready(SessionOutput::Closed) => Poll::Ready(None),
            Poll::Ready(SessionOutput::Lost) => {
                *stopped = true;
                lost(dead, cx)
            }
            Poll::Pending if runner_closed => {
                *stopped = true;
                lost(dead, cx)
            }
            Poll::Pending => Poll::Pending,
        }
    }
}
impl<O> Stream for WorkerResults<O> {
    type Item = O;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        Self::poll_value(&*this.output, &mut this.stopped, cx, &mut this.dead)
    }
}
impl<O> Drop for WorkerResults<O> {
    fn drop(&mut self) {
        self.output.close_receiver();
    }
}

trait Input<I> {
    fn send(&self, input: I);
    fn clone_sender(&self);
    fn close_sender(&self);
}
trait Output<O> {
    fn poll(&self, cx: &mut Context<'_>) -> Poll<SessionOutput<O>>;
    fn close_receiver(&self);
    fn inner(&self) -> &Inner;
}
#[derive(Er)]
pub(super) struct EncodeLatestErr {
    pub(super) cause: WorkerCause,
}
pub(super) trait Service {
    fn operation(&self) -> &'static str;
    fn take(&self) -> ErResult<Vec<u8>, EncodeLatestErr>;
    fn answer(
        &self,
        output: Result<Payload<'static>, WireFailure>,
        record: &dyn Fn(WireFailure) -> WireFailure,
    ) -> Option<WireFailure>;
}

struct Shared<I, O> {
    inner: Rc<Inner>,
    operation: AktorOperation,
    slot: RefCell<Slot<I, O>>,
    this: Weak<Self>,
    wake_callback: Rc<dyn Fn() -> bool>,
    encoder: Encoder<I>,
    decoder: Decoder<O>,
}

struct Slot<I, O> {
    pending: Option<I>,
    output: Option<O>,
    in_flight: bool,
    senders: usize,
    discard_output: bool,
    failed: bool,
    wake: Option<Waker>,
}

impl<I: 'static, O: 'static> Shared<I, O> {
    fn schedule(&self) {
        {
            let slot = self.slot.borrow();

            if slot.in_flight || slot.pending.is_none() || slot.failed || self.inner.failed.get() {
                return;
            }
        }

        let id = self.inner.next.get();
        let Some(next) = id.checked_add(1) else {
            self.inner.fail(WorkerCause::Protocol);
            return;
        };

        self.inner.next.set(next);

        let Some(this) = self.this.upgrade() else {
            return;
        };

        self.slot.borrow_mut().in_flight = true;
        self.inner.outstanding.borrow_mut().insert(
            id,
            Work {
                operation: self.operation,
                answer: None,
                input: None,
                service: Some(Box::new(ServiceCall(this))),
                _permits: None,
            },
        );

        self.inner.queue.borrow_mut().push_back(id);
        self.inner.pump();
    }

    fn wake(&self) {
        let wake = self.slot.borrow_mut().wake.take();

        if let Some(wake) = wake {
            wake.wake();
        }
    }
}

struct ServiceCall<I, O>(Rc<Shared<I, O>>);
impl<I: 'static, O: 'static> Service for ServiceCall<I, O> {
    fn operation(&self) -> &'static str {
        self.0.operation.name
    }

    fn take(&self) -> ErResult<Vec<u8>, EncodeLatestErr> {
        let input = self
            .0
            .slot
            .borrow_mut()
            .pending
            .take()
            .er(|_| WorkerCause::Protocol)?;

        crate::worker::wire::codec((self.0.encoder)(&input), || EncodeLatestErr {
            cause: WorkerCause::Codec,
        })
    }

    fn answer(
        &self,
        output: Result<Payload<'static>, WireFailure>,
        record: &dyn Fn(WireFailure) -> WireFailure,
    ) -> Option<WireFailure> {
        let output = output.and_then(|bytes| {
            let slot = self.0.slot.borrow();
            if slot.discard_output || slot.pending.is_some() {
                return Ok(None);
            }

            drop(slot);
            (self.0.decoder)(&bytes).map(Some)
        });

        let mut slot = self.0.slot.borrow_mut();
        slot.in_flight = false;

        let output = match output {
            Ok(output) => output,
            Err(error) => {
                slot.failed = true;
                let pending = slot.pending.take();

                drop(slot);
                let error = record(error);
                self.0.wake();
                drop(pending);
                return Some(error);
            }
        };

        // A user codec can send again or drop the results while decoding.
        if slot.pending.is_some() {
            drop(slot);
            self.0.schedule();
            return None;
        }
        if slot.discard_output {
            drop(slot);
            return None;
        }

        let discarded = core::mem::replace(&mut slot.output, output);
        drop(slot);
        self.0.wake();
        drop(discarded);
        None
    }
}

impl<I: 'static, O: 'static> Input<I> for Shared<I, O> {
    fn send(&self, input: I) {
        let (pending, unread) = {
            let mut slot = self.slot.borrow_mut();

            if slot.failed || self.inner.closed.get() {
                return;
            }

            (slot.pending.replace(input), slot.output.take())
        };

        self.schedule();
        drop(pending);
        drop(unread);
    }

    fn clone_sender(&self) {
        self.slot.borrow_mut().senders += 1;
    }

    fn close_sender(&self) {
        let mut slot = self.slot.borrow_mut();

        slot.senders = slot.senders.saturating_sub(1);
        drop(slot);
        self.wake();
    }
}
impl<I, O> Output<O> for Shared<I, O> {
    fn poll(&self, cx: &mut Context<'_>) -> Poll<SessionOutput<O>> {
        let replacement = cx.waker().clone();
        let mut slot = self.slot.borrow_mut();

        if slot.failed {
            return Poll::Ready(SessionOutput::Lost);
        }

        if let Some(output) = slot.output.take() {
            return Poll::Ready(SessionOutput::Value(output));
        }

        let in_flight = slot.in_flight || slot.pending.is_some();

        if slot.senders == 0 && !in_flight {
            return Poll::Ready(SessionOutput::Closed);
        }

        if let Some(result) = &*self.inner.finished.borrow() {
            return Poll::Ready(if in_flight || self.inner.runner || result.is_err() {
                SessionOutput::Lost
            } else {
                SessionOutput::Closed
            });
        }

        let previous = slot.wake.replace(replacement);

        drop(slot);
        drop(previous);
        Poll::Pending
    }

    fn inner(&self) -> &Inner {
        &self.inner
    }

    fn close_receiver(&self) {
        let mut slot = self.slot.borrow_mut();

        slot.discard_output = true;

        let output = slot.output.take();
        let wake = slot.wake.take();

        drop(slot);
        drop(output);
        drop(wake);
    }
}
impl<S, I: 'static, O: 'static, Role, W: AktorWorkerContract<State = S, Role = Role>, C>
    Session<S, I, O, Role, C> for &AktorWorker<W>
where
    C: Codec<I> + Codec<O>,
{
    type Sender = AktorWorkerLatestSender<I>;
    type Results = AktorLatestResults<O>;

    fn session<F>(self, operation: AktorOperation, _function: F) -> (Self::Sender, Self::Results)
    where
        F: for<'s> AsyncFnOnce(&'s mut S, I) -> O + Clone + Send + 'static,
    {
        <Self as WorkerSession<S, I, O, Role, C>>::open_session(self, operation)
    }
}

impl<S, I: 'static, O: 'static, Role, W: AktorWorkerContract<State = S, Role = Role>, C>
    WorkerSession<S, I, O, Role, C> for &AktorWorker<W>
where
    C: Codec<I> + Codec<O>,
{
    type Sender = AktorWorkerLatestSender<I>;
    type Results = AktorLatestResults<O>;

    fn open_session(self, operation: AktorOperation) -> (Self::Sender, Self::Results) {
        let shared = Rc::new_cyclic(|this: &Weak<Shared<I, O>>| Shared {
            inner: self.inner.clone(),
            operation,
            encoder: <C as Codec<I>>::encode,
            decoder: decode_output::<C, O>,
            this: this.clone(),
            wake_callback: Rc::new({
                let weak = this.clone();

                move || {
                    weak.upgrade().is_some_and(|shared| {
                        shared.wake();
                        true
                    })
                }
            }),
            slot: RefCell::new(Slot {
                pending: None,
                output: None,
                in_flight: false,
                senders: 1,
                discard_output: false,
                failed: false,
                wake: None,
            }),
        });

        self.inner.register_session(&shared.wake_callback);
        (
            AktorWorkerLatestSender {
                input: shared.clone(),
            },
            WorkerResults {
                output: shared,
                stopped: false,
                dead: crate::turn::DeadCall::new(operation),
            }
            .into(),
        )
    }
}

impl<S, I, O, Lease, Role, W: AktorWorkerContract<State = S, Role = Role>, C>
    crate::latest::TypedSession<S, I, O, Lease, Role, C> for &AktorWorker<W>
where
    Self: crate::latest::Session<S, I, O, Role, C>,
{
    type Sender<Fut> = <Self as crate::latest::Session<S, I, O, Role, C>>::Sender;
    type Results = <Self as crate::latest::Session<S, I, O, Role, C>>::Results;

    fn session<F, Fut>(
        self,
        operation: AktorOperation,
        function: F,
        _: fn(Lease, I) -> Fut,
    ) -> (Self::Sender<Fut>, Self::Results)
    where
        F: for<'s> AsyncFnOnce(&'s mut S, I) -> O + Clone + Send + 'static,
        Fut: core::future::Future<Output = (Lease, O)>,
    {
        <Self as crate::latest::Session<S, I, O, Role, C>>::session(self, operation, function)
    }
}
