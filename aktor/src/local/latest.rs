#[cfg(test)]
mod tests;

use super::*;
use crate::latest::{
    Session,
    slot::{Input, Owner, Read, Slot, sender},
};
use crate::message::body::{Body, Packed, keep_during};
use crate::report::LastInputLost;
use core::future::poll_fn;
use core::pin::Pin;
use core::task::Context;

pub struct AktorLocalLatestSender<I> {
    input: Rc<dyn Input<I>>,
}
sender!(AktorLocalLatestSender);

pub struct AktorLocalLatestResults<O> {
    output: Rc<dyn Output<O>>,
    dead: Dead,
}
impl<O> AktorLocalLatestResults<O> {
    pub async fn next(&mut self) -> Option<O> {
        let mut dead = self.dead.fresh();
        poll_fn(|cx| self.output.poll(cx, &mut dead)).await
    }
}
impl<O> futures_core::Stream for AktorLocalLatestResults<O> {
    type Item = O;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<O>> {
        let this = self.get_mut();
        this.output.poll(cx, &mut this.dead)
    }
}
impl<O> Drop for AktorLocalLatestResults<O> {
    fn drop(&mut self) {
        self.output.close_receiver();
    }
}

trait Output<O> {
    fn poll(&self, cx: &mut Context<'_>, dead: &mut Dead) -> Poll<Option<O>>;
    fn close_receiver(&self);
}

struct Shared<S, I, O, F, Role> {
    handle: AktorLocal<S, Role, ()>,
    slot: RefCell<Slot<I, O>>,
    function: F,
    operation: crate::operation::AktorOperation,
    this: Weak<Self>,
    wake_callback: Rc<dyn Fn()>,
}

impl<S, I, O, F, Role> Drop for Shared<S, I, O, F, Role> {
    fn drop(&mut self) {
        self.handle.inner.sessions.ended();
    }
}

struct LatestJob<S, I, O, F, Role> {
    shared: Rc<Shared<S, I, O, F, Role>>,
    finished: Cell<bool>,
}
impl<S, I, O, F, Role> Drop for LatestJob<S, I, O, F, Role> {
    fn drop(&mut self) {
        if self.finished.get() {
            return;
        }

        let lost = self.shared.slot.borrow_mut().fail(());
        if lost.0.is_some() {
            self.shared.report_lost_input();
        }

        let inner = &self.shared.handle.inner;
        let discard = |(pending, output, wake)| {
            inner.wake_one(wake);
            drop(keep_during(output, || drop(pending)));
        };

        #[cfg(feature = "std")]
        panic::run_each([lost], discard, |payload| {
            inner.save_panic(crate::AktorPhase::Drop, payload);
        });
        #[cfg(not(feature = "std"))]
        discard(lost);
    }
}

impl<S, I, O, F, Role> Shared<S, I, O, F, Role> {
    #[cold]
    fn report_lost_input(&self) {
        let completion = &self.handle.inner.completion;
        if completion.late_call(self.operation) {
            return;
        }

        let mut slot = self.slot.borrow_mut();
        let stopped = slot.failed.is_some() || completion.lost.get();
        #[cfg(aktor_browser_local)]
        if !stopped && !slot.discard_output && completion.runner.get() {
            return;
        }
        if core::mem::replace(&mut slot.loss_reported, true) {
            return;
        }
        drop(slot);

        if !stopped {
            completion.late_input(self.operation);
            return;
        }
        let lost = LastInputLost::stopped();
        completion.record_error(er_new!(self.operation.phase(), lost), None);
    }
}

impl<S: 'static, I: 'static, O: 'static, Role: 'static, F> Input<I> for Shared<S, I, O, F, Role>
where
    F: Body<S, I, O> + Clone,
{
    fn send(&self, input: I) {
        let inner = &self.handle.inner;
        if !inner.is_open() {
            #[cfg(aktor_browser_local)]
            {
                self.slot.borrow_mut().refused = true;
            }
            self.report_lost_input();
            return;
        }

        let mut slot = self.slot.borrow_mut();
        if slot.ended {
            return;
        }
        if slot.failed.is_some() {
            drop(slot);
            self.report_lost_input();
            return;
        }

        let (previous, unread) = slot.replace(input);
        drop(slot);

        if previous.is_none()
            && let Some(shared) = self.this.upgrade()
        {
            let message = Message {
                operation: self.operation,
                job: Rc::new(LatestJob {
                    shared,
                    finished: Cell::new(false),
                }),
            };

            inner.queue.borrow_mut().services.push_back(message);
            inner.wake_owner();
        }

        drop(previous);
        drop(unread);
    }

    fn clone_sender(&self) {
        self.slot.borrow_mut().senders += 1;
    }

    fn close_sender(&self) {
        let wake = self.slot.borrow_mut().close_sender();
        self.handle.inner.wake_one(wake);
    }
}
impl<S, I, O, F, Role> Output<O> for Shared<S, I, O, F, Role> {
    fn poll(&self, cx: &mut Context<'_>, dead: &mut Dead) -> Poll<Option<O>> {
        let completion = &self.handle.inner.completion;
        #[cfg(aktor_browser_local)]
        let runner_closed = completion.runner_closed(dead, cx);

        let mut replacement = StoredWaker::of(cx);
        let owner = match completion.result.get() {
            #[cfg(aktor_browser_local)]
            Some(_) if completion.runner.get() => Owner::Lost,
            Some(Err(_)) => Owner::Lost,
            Some(Ok(())) if completion.stopped.get() || completion.cut.get() => Owner::Lost,
            Some(Ok(())) => Owner::Closed,
            #[cfg(aktor_browser_local)]
            None if runner_closed => Owner::Lost,
            None => Owner::Running,
        };

        let mut slot = self.slot.borrow_mut();
        match slot.poll(owner, &mut replacement) {
            Poll::Ready(Read::Value(output)) => Poll::Ready(Some(output)),
            Poll::Ready(Read::Closed) => Poll::Ready(None),
            Poll::Ready(Read::Lost) => {
                slot.failed = Some(());
                drop(slot);
                completion.lost(dead, cx)
            }
            Poll::Pending => Poll::Pending,
        }
    }

    fn close_receiver(&self) {
        let discarded = self.slot.borrow_mut().close_receiver();
        drop(discarded);
    }
}

impl<S: 'static, I: 'static, O: 'static, Role: 'static, F> Job for LatestJob<S, I, O, F, Role>
where
    F: Body<S, I, O> + Clone,
{
    fn run<'a>(
        &'a self,
        state: &'a mut dyn Any,
        hooks: &'a mut hooks::CallHooks<dyn Any>,
        operation: AktorOperation,
    ) -> LocalFuture<'a, ()> {
        Box::pin(async move {
            let Some(input) = self.shared.slot.borrow_mut().begin() else {
                self.finished.set(true);
                return;
            };

            let (input, function) = keep_during(input, || self.shared.function.clone());

            let call = Packed::new(input, function.kept());
            let around = Around {
                hooks: hooks.around(),
                operation,
                answer: Some(self),
            };

            F::run(state, call, around).await;
        })
    }
}
impl<S, I, O, F, Role> Answers<O> for LatestJob<S, I, O, F, Role> {
    fn answer(&self, output: O) {
        self.finished.set(true);

        let (discarded, wake) = self.shared.slot.borrow_mut().finish(Some(output));
        self.shared.handle.inner.wake_one(wake);
        drop(discarded);
    }
}
impl<S: 'static, I: 'static, O: 'static, Role: 'static, Member: Copy + Send + Sync + 'static>
    Session<S, I, O, Role> for &AktorLocal<S, Role, Member>
{
    type Sender = AktorLocalLatestSender<I>;
    type Results = AktorLocalLatestResults<O>;

    fn open<F>(
        self,
        operation: crate::operation::AktorOperation,
        function: F,
    ) -> (Self::Sender, Self::Results)
    where
        F: Body<S, I, O> + Clone,
    {
        let shared = Rc::new_cyclic(|this: &Weak<Shared<S, I, O, F, Role>>| Shared {
            handle: self.with_membership(()),
            slot: RefCell::new(Slot::new()),
            function,
            operation,
            this: this.clone(),
            wake_callback: Rc::new({
                let weak = this.clone();

                move || {
                    if let Some(shared) = weak.upgrade() {
                        let wake = shared.slot.borrow_mut().wake.take();
                        shared.handle.inner.wake_one(wake);
                    }
                }
            }),
        });

        self.inner.sessions.register(&shared.wake_callback);
        (
            AktorLocalLatestSender {
                input: shared.clone(),
            },
            AktorLocalLatestResults {
                output: shared,
                dead: Dead::new(operation),
            },
        )
    }
}

impl<S: 'static, I, O, Lease, Role, Wire, Member: Copy + Send + Sync + 'static>
    crate::latest::TypedSession<S, I, O, Lease, Role, Wire> for &AktorLocal<S, Role, Member>
where
    Self: crate::latest::Session<S, I, O, Role>,
{
    type Sender<F, Fut> = <Self as crate::latest::Session<S, I, O, Role>>::Sender;
    type Results = <Self as crate::latest::Session<S, I, O, Role>>::Results;

    #[inline(always)]
    fn session<F, Fut>(
        self,
        operation: AktorOperation,
        function: F,
    ) -> (Self::Sender<F, Fut>, Self::Results)
    where
        F: Body<S, I, O> + Clone,
    {
        crate::latest::Session::open(self, operation, function)
    }
}

shows! {
    [I] AktorLocalLatestSender<I>;
}
#[cfg(feature = "std")]
shows! {
    [O] AktorLocalLatestResults<O> (results => call: results.dead.call());
}
#[cfg(not(feature = "std"))]
shows! {
    [O] AktorLocalLatestResults<O>;
}
