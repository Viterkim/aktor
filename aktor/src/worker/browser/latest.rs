pub use crate::setup::runner::AktorBrowserLatestResults;

use super::*;
use crate::AktorPhase;
use crate::group::shutdown::contain_drop;
use crate::latest::{
    TypedSession, WorkerSession,
    slot::{Input, Owner, Read, Slot, sender},
};
use crate::message::body::Body;
use crate::report::LastInputLost;
use crate::waker::StoredWaker;
use core::{
    future::poll_fn,
    pin::Pin,
    task::{Context, Poll},
};
use futures_util::Stream;

pub struct AktorWebWorkerLatestSender<I> {
    input: Rc<dyn Input<I>>,
}
sender!(AktorWebWorkerLatestSender);

pub struct WorkerResults<O> {
    stopped: bool,
    dead: DeadCall,
    output: Rc<dyn Output<O>>,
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
        dead: &mut DeadCall,
    ) -> Poll<Option<O>> {
        let inner = output.inner();
        let lost = |dead: &mut DeadCall, cx: &mut Context<'_>| {
            let runner = inner.runner.then_some((&inner.group, &*inner.name));
            dead.pending_in_group(cx, runner)
        };
        if *stopped {
            return lost(dead, cx);
        }

        let runner_closed = inner.runner && dead.runner_closed(cx, &inner.group);
        match output.poll(cx, runner_closed) {
            Poll::Ready(Read::Value(value)) => Poll::Ready(Some(value)),
            Poll::Ready(Read::Closed) => Poll::Ready(None),
            Poll::Ready(Read::Lost) => {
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

trait Output<O> {
    fn poll(&self, cx: &mut Context<'_>, runner_closed: bool) -> Poll<Read<O>>;
    fn close_receiver(&self);
    fn inner(&self) -> &Inner;
}

pub(super) trait Service {
    fn take(&self) -> ErResult<Payload<'static>, WorkerCause>;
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
    wake_callback: Rc<dyn Fn()>,
    encoder: Encoder<I>,
    decoder: Decoder<O>,
}
impl<I, O> Drop for Shared<I, O> {
    fn drop(&mut self) {
        self.inner.sessions.ended();
    }
}
impl<I, O> Shared<I, O> {
    #[cold]
    fn report_lost_input(&self) {
        let inner = &self.inner;
        if inner.group.late_call(&inner.name, self.operation)
            || !matches!(*inner.ready.borrow(), Some(Ok(())))
        {
            return;
        }

        let mut slot = self.slot.borrow_mut();
        let stopped = slot.failed.is_some() || inner.failed.get();
        if !stopped && !slot.discard_output && inner.runner {
            return;
        }
        if core::mem::replace(&mut slot.loss_reported, true) {
            return;
        }
        drop(slot);

        if !stopped {
            inner.group.late_input(&inner.name, self.operation);
            return;
        }
        let source = inner.source(self.operation.phase());
        let lost = LastInputLost::stopped();
        let failure = crate::AktorFailureInput::from_tree(er_new!(source, lost));
        inner.group.record_failure(failure, false, |_| {});
    }
}

impl<I: 'static, O: 'static> Shared<I, O> {
    fn schedule(&self) {
        if self.inner.failed.get() {
            return;
        }

        let Some(this) = self.this.upgrade() else {
            return;
        };
        let id = self.inner.next_id();
        self.inner
            .enqueue(id, self.operation, Job::Latest(Some(this)));
    }

    fn wake(&self, wake: StoredWaker) {
        wake.wake(|payload| self.inner.group.driver_panicked(payload));
    }
}

impl<I: 'static, O: 'static> Service for Shared<I, O> {
    fn take(&self) -> ErResult<Payload<'static>, WorkerCause> {
        let input = self
            .slot
            .borrow_mut()
            .begin()
            .er(|| WorkerCause::no_input(self.operation.name))?;

        let sent = codec(move || (self.encoder)(&input))?;
        Ok(Payload::from(sent))
    }

    fn answer(
        &self,
        output: Result<Payload<'static>, WireFailure>,
        record: &dyn Fn(WireFailure) -> WireFailure,
    ) -> Option<WireFailure> {
        let output = output.and_then(|bytes| {
            if !self.slot.borrow().wants_output() {
                return Ok(None);
            }

            (self.decoder)(&bytes).map(Some)
        });

        let mut slot = self.slot.borrow_mut();
        let output = match output {
            Ok(output) => output,
            Err(error) => {
                let (pending, unread, wake) = slot.fail(());

                drop(slot);
                let error = record(error);
                if pending.is_some() {
                    self.report_lost_input();
                }
                self.wake(wake);

                let (group, source) = (&self.inner.group, || self.inner.source(AktorPhase::Drop));
                contain_drop(pending, group, source());
                contain_drop(unread, group, source());
                return Some(error);
            }
        };

        let (discarded, wake) = slot.finish(output);
        let pending = slot.pending.is_some();
        drop(slot);

        if pending {
            self.schedule();
        }
        self.wake(wake);
        drop(discarded);
        None
    }
}

impl<I: 'static, O: 'static> Input<I> for Shared<I, O> {
    fn send(&self, input: I) {
        if self.inner.closed.get() {
            self.slot.borrow_mut().refused = true;
            self.report_lost_input();
            return;
        }

        let mut slot = self.slot.borrow_mut();
        if slot.failed.is_some() {
            drop(slot);
            self.report_lost_input();
            return;
        }

        let (pending, unread) = slot.replace(input);
        let schedule = pending.is_none() && !slot.running;
        drop(slot);

        if schedule {
            self.schedule();
        }
        drop(pending);
        drop(unread);
    }

    fn clone_sender(&self) {
        self.slot.borrow_mut().senders += 1;
    }

    fn close_sender(&self) {
        let wake = self.slot.borrow_mut().close_sender();
        self.wake(wake);
    }
}
impl<I, O> Output<O> for Shared<I, O> {
    fn poll(&self, cx: &mut Context<'_>, runner_closed: bool) -> Poll<Read<O>> {
        let mut replacement = StoredWaker::of(cx);
        let mut slot = self.slot.borrow_mut();
        let owner = match self.inner.finished.get() {
            None if runner_closed => Owner::Lost,
            None => Owner::Running,
            Some(Ok(())) if !self.inner.runner && !slot.in_flight() => Owner::Closed,
            Some(_) => Owner::Lost,
        };

        slot.poll(owner, &mut replacement)
    }

    fn inner(&self) -> &Inner {
        &self.inner
    }

    fn close_receiver(&self) {
        let discarded = self.slot.borrow_mut().close_receiver();
        drop(discarded);
    }
}
impl<S: AktorWebWorkerContract, I: 'static, O: 'static, Role, C> WorkerSession<S, I, O, Role, C>
    for &AktorWebWorker<S, Role>
where
    C: Codec<I> + Codec<O>,
{
    type Sender = AktorWebWorkerLatestSender<I>;
    type Results = AktorBrowserLatestResults<O>;

    fn open_session(self, operation: AktorOperation) -> (Self::Sender, Self::Results) {
        let shared = Rc::new_cyclic(|this: &Weak<Shared<I, O>>| Shared {
            inner: self.inner.clone(),
            operation,
            encoder: <C as Codec<I>>::encode_same_program,
            decoder: decode_output::<C, O>,
            this: this.clone(),
            wake_callback: Rc::new({
                let weak = this.clone();

                move || {
                    if let Some(shared) = weak.upgrade() {
                        let wake = shared.slot.borrow_mut().wake.take();
                        shared.wake(wake);
                    }
                }
            }),
            slot: RefCell::new(Slot::new()),
        });

        self.inner.sessions.register(&shared.wake_callback);
        (
            AktorWebWorkerLatestSender {
                input: shared.clone(),
            },
            WorkerResults {
                output: shared,
                stopped: false,
                dead: DeadCall::new(operation),
            }
            .into(),
        )
    }
}

impl<S: AktorWebWorkerContract, I: 'static, O: 'static, Lease, Role, C>
    TypedSession<S, I, O, Lease, Role, C> for &AktorWebWorker<S, Role>
where
    C: Codec<I> + Codec<O>,
{
    type Sender<F, Fut> = AktorWebWorkerLatestSender<I>;
    type Results = AktorBrowserLatestResults<O>;

    #[inline(always)]
    fn session<F, Fut>(
        self,
        operation: AktorOperation,
        _: F,
    ) -> (Self::Sender<F, Fut>, Self::Results)
    where
        F: Body<S, I, O> + Clone,
    {
        WorkerSession::<S, I, O, Role, C>::open_session(self, operation)
    }
}

shows! {
    [I] AktorWebWorkerLatestSender<I>;
    [O] WorkerResults<O> (results => call: results.dead.call());
}
