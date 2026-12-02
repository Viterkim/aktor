#[cfg(test)]
mod tests;

use super::*;
use crate::latest::{SendLatest, Session};
use core::pin::Pin;
use core::task::Context;
use core::{future::poll_fn, ops::AsyncFnOnce};

pub struct LatestSender<I> {
    input: Rc<dyn Input<I>>,
}
impl<I> Clone for LatestSender<I> {
    fn clone(&self) -> Self {
        self.input.clone_sender();
        Self {
            input: self.input.clone(),
        }
    }
}
impl<I> Drop for LatestSender<I> {
    fn drop(&mut self) {
        self.input.close_sender();
    }
}
impl<I> SendLatest<I> for LatestSender<I> {
    fn send(&self, input: I) {
        self.input.send(input);
    }
}

pub struct LatestResults<O> {
    output: Rc<dyn Output<O>>,
}
impl<O> LatestResults<O> {
    pub async fn next(
        &mut self,
    ) -> Option<Result<O, (crate::delivery::AktorDeliveryError, alloc::string::String)>> {
        poll_fn(|cx| self.output.poll(cx)).await
    }
}
impl<O> futures_core::Stream for LatestResults<O> {
    type Item = Result<O, (crate::delivery::AktorDeliveryError, alloc::string::String)>;

    fn poll_next(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<O, (crate::delivery::AktorDeliveryError, alloc::string::String)>>> {
        self.output.poll(cx)
    }
}
impl<O> Drop for LatestResults<O> {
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
    fn poll(
        &self,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<O, (crate::delivery::AktorDeliveryError, alloc::string::String)>>>;
    fn close_receiver(&self);
}

struct Shared<S, I, O, F, Role, Clock, End> {
    handle: Handle<S, Role, Clock, End, ()>,
    state: RefCell<Slot<I, O>>,
    function: RefCell<F>,
    operation: crate::operation::Operation,
    this: Weak<Self>,
    wake_callback: Rc<dyn Fn() -> bool>,
}

struct Slot<I, O> {
    revision: u64,
    pending: Option<I>,
    output: Option<O>,
    scheduled: bool,
    running: bool,
    senders: usize,
    receiver: bool,
    failed: Option<Option<crate::Delivery>>,
    wake: Option<Waker>,
}

struct LatestJob<S, I, O, F, Role, Clock, End> {
    shared: Rc<Shared<S, I, O, F, Role, Clock, End>>,
    finished: bool,
}
impl<S, I, O, F, Role, Clock, End> Drop for LatestJob<S, I, O, F, Role, Clock, End> {
    fn drop(&mut self) {
        if self.finished {
            return;
        }

        let mut slot = self.shared.state.borrow_mut();

        slot.failed = Some(self.shared.handle.inner.completion.lost.get().cloned());
        slot.scheduled = false;
        slot.running = false;

        let pending = slot.pending.take();
        let output = slot.output.take();
        let wake = slot.wake.take();

        drop(slot);
        if let Some(wake) = wake {
            crate::local::wake(wake);
        }
        drop((pending, output));
    }
}

impl<S: 'static, I: 'static, O: 'static, Role, F, Clock: 'static, End: 'static>
    Shared<S, I, O, F, Role, Clock, End>
where
    Role: 'static,
    F: for<'s> AsyncFnOnce(&'s mut S, I) -> O + Clone + 'static,
{
    fn schedule(&self) {
        let this = {
            let mut slot = self.state.borrow_mut();

            if slot.scheduled
                || slot.running
                || !slot.receiver
                || slot.failed.is_some()
                || slot.pending.is_none()
            {
                return;
            }

            let Some(this) = self.this.upgrade() else {
                return;
            };

            slot.scheduled = true;
            this
        };

        self.handle.inner.service(Message {
            operation: self.operation,
            job: Box::new(LatestJob {
                shared: this,
                finished: false,
            }),
        });
    }
}
impl<S: 'static, I: 'static, O: 'static, Role: 'static, F, Clock: 'static, End: 'static> Input<I>
    for Shared<S, I, O, F, Role, Clock, End>
where
    F: for<'s> AsyncFnOnce(&'s mut S, I) -> O + Clone + 'static,
{
    fn send(&self, input: I) {
        let mut slot = self.state.borrow_mut();

        if !slot.receiver || slot.failed.is_some() || !self.handle.inner.open.get() {
            return;
        }

        slot.revision = slot.revision.wrapping_add(1);

        let previous = slot.pending.replace(input);
        let unread = slot.output.take();

        drop(slot);
        self.schedule();
        drop(previous);
        drop(unread);
    }

    fn clone_sender(&self) {
        self.state.borrow_mut().senders += 1;
    }

    fn close_sender(&self) {
        let mut slot = self.state.borrow_mut();

        slot.senders = slot.senders.saturating_sub(1);

        let wake = slot.wake.take();

        drop(slot);

        if let Some(wake) = wake {
            crate::local::wake(wake);
        }
    }
}
impl<S, I, O, F, Role, Clock, End> Output<O> for Shared<S, I, O, F, Role, Clock, End> {
    fn poll(
        &self,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<O, (crate::delivery::AktorDeliveryError, alloc::string::String)>>> {
        let replacement = cx.waker().clone();
        let mut slot = self.state.borrow_mut();

        if !slot.receiver {
            return Poll::Ready(None);
        }

        if slot.failed.is_none()
            && let Some(output) = slot.output.take()
        {
            return Poll::Ready(Some(Ok(output)));
        }

        // A job cut by the owner leaves its input lost, even when `end` went fine after it.
        let finished = self
            .handle
            .result
            .outcome
            .borrow()
            .as_ref()
            .map(Result::is_err);

        if let Some(outcome) = slot.failed.take().or_else(|| {
            finished.filter(|failed| *failed).map(|_| {
                self.handle
                    .inner
                    .completion
                    .lost
                    .get()
                    .cloned()
                    .or_else(|| {
                        self.handle
                            .inner
                            .completion
                            .returned
                            .borrow()
                            .first()
                            .cloned()
                    })
            })
        }) {
            slot.receiver = false;
            let error = crate::Delivery::reported(outcome.as_ref());
            return Poll::Ready(Some(Err(error)));
        }

        if (slot.senders == 0 || finished.is_some())
            && slot.pending.is_none()
            && !slot.running
            && !slot.scheduled
        {
            slot.receiver = false;
            return Poll::Ready(None);
        }

        let previous = slot.wake.replace(replacement);

        drop(slot);
        drop(previous);
        Poll::Pending
    }

    fn close_receiver(&self) {
        let mut slot = self.state.borrow_mut();

        slot.receiver = false;

        let pending = slot.pending.take();
        let output = slot.output.take();
        let wake = slot.wake.take();
        let scheduled = slot.scheduled;

        drop(slot);
        if scheduled {
            self.handle
                .inner
                .cancel_service(self.this.as_ptr() as usize);
        }
        drop(pending);
        drop(output);
        drop(wake);
    }
}

impl<S: 'static, I: 'static, O: 'static, Role: 'static, F, Clock: 'static, End: 'static> Job<S>
    for LatestJob<S, I, O, F, Role, Clock, End>
where
    F: for<'s> AsyncFnOnce(&'s mut S, I) -> O + Clone + 'static,
{
    fn service_id(&self) -> Option<usize> {
        Some(Rc::as_ptr(&self.shared) as usize)
    }

    fn run<'a>(
        &'a mut self,
        state: &'a mut S,
        hooks: &'a mut hooks::CallHooks<S>,
        operation: Operation,
    ) -> LocalFuture<'a, ()> {
        Box::pin(async move {
            let (revision, input) = {
                let mut slot = self.shared.state.borrow_mut();

                slot.scheduled = false;

                if !slot.receiver {
                    self.finished = true;
                    return;
                }

                let Some(input) = slot.pending.take() else {
                    self.finished = true;
                    return;
                };

                slot.running = true;
                (slot.revision, input)
            };

            let (input, function) =
                hooks::keep_during(input, || self.shared.function.borrow().clone());

            let (function, input) = hooks.before_call(state, operation, function, input);

            let output = function(state, input).await;

            let output = hooks.after_call(state, operation, output);
            self.finished = true;

            let mut slot = self.shared.state.borrow_mut();

            slot.running = false;

            let discarded = if slot.receiver && slot.revision == revision {
                slot.output.replace(output)
            } else {
                Some(output)
            };

            let wake = slot.wake.take();

            drop(slot);
            if let Some(wake) = wake {
                crate::local::wake(wake);
            }

            self.shared.schedule();
            drop(discarded);
        })
    }
}
impl<
    S: 'static,
    I: 'static,
    O: 'static,
    Role: 'static,
    Clock: 'static,
    End: 'static,
    Member: Copy + Send + Sync + 'static,
> Session<S, I, O, Role> for &Handle<S, Role, Clock, End, Member>
{
    type Sender = LatestSender<I>;
    type Results = LatestResults<O>;

    fn session<F>(
        self,
        operation: crate::operation::Operation,
        function: F,
    ) -> (Self::Sender, Self::Results)
    where
        F: for<'s> AsyncFnOnce(&'s mut S, I) -> O + Clone + Send + 'static,
    {
        let shared = Rc::new_cyclic(|this: &Weak<Shared<S, I, O, F, Role, Clock, End>>| Shared {
            handle: self.with_membership(()),
            state: RefCell::new(Slot {
                revision: 0,
                pending: None,
                output: None,
                scheduled: false,
                running: false,
                senders: 1,
                receiver: true,
                failed: None,
                wake: None,
            }),
            function: RefCell::new(function),
            operation,
            this: this.clone(),
            wake_callback: Rc::new({
                let weak = this.clone();

                move || {
                    weak.upgrade().is_some_and(|shared| {
                        let wake = shared.state.borrow_mut().wake.take();

                        if let Some(wake) = wake {
                            crate::local::wake(wake);
                        }

                        true
                    })
                }
            }),
        });

        self.inner.register_session(&shared.wake_callback);
        (
            LatestSender {
                input: shared.clone(),
            },
            LatestResults { output: shared },
        )
    }
}

impl<S: 'static, I, O, Lease, Role, Clock, End, Wire, Member: Copy + Send + Sync + 'static>
    crate::latest::TypedSession<S, I, O, Lease, Role, Wire> for &Handle<S, Role, Clock, End, Member>
where
    Self: crate::latest::Session<S, I, O, Role>,
{
    type Sender<Fut> = <Self as crate::latest::Session<S, I, O, Role>>::Sender;
    type Results = <Self as crate::latest::Session<S, I, O, Role>>::Results;

    fn session<F, Fut>(
        self,
        operation: Operation,
        function: F,
        _: fn(Lease, I) -> Fut,
    ) -> (Self::Sender<Fut>, Self::Results)
    where
        F: for<'s> AsyncFnOnce(&'s mut S, I) -> O + Clone + Send + 'static,
        Fut: core::future::Future<Output = (Lease, O)>,
    {
        crate::latest::Session::session(self, operation, function)
    }
}
