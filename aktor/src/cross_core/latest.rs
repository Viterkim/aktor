use super::*;
#[cfg(feature = "std")]
use crate::local::panic;
use crate::{
    dispatch::OwnedState,
    latest::{
        Session, TypedSession,
        slot::{Input, Owner, Read, Slot, sender},
    },
    message::body::{Answers, Around, Body, Packed, keep_during},
};
use core::{
    cell::Cell,
    future::poll_fn,
    pin::Pin,
    task::{Context, Poll},
};

pub struct AktorCrossCoreLatestSender<I> {
    input: Arc<dyn Input<I> + Send + Sync>,
}
sender!(AktorCrossCoreLatestSender);
impl<I> AktorCrossCoreLatestSender<I> {
    pub fn send(&self, input: I) {
        self.input.send(input);
    }
}

pub struct AktorCrossCoreLatestResults<O> {
    output: Box<dyn Output<O>>,
    completed: Option<Listener>,
    dead: Dead,
}
impl<O> AktorCrossCoreLatestResults<O> {
    pub async fn next(&mut self) -> Option<O> {
        let mut dead = self.dead.fresh();
        poll_fn(|cx| self.output.poll(cx, &mut dead, &mut self.completed)).await
    }
}
impl<O> futures_core::Stream for AktorCrossCoreLatestResults<O> {
    type Item = O;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<O>> {
        let this = self.get_mut();
        this.output.poll(cx, &mut this.dead, &mut this.completed)
    }
}
impl<O> Drop for AktorCrossCoreLatestResults<O> {
    fn drop(&mut self) {
        self.output.close_receiver();
    }
}

trait Output<O>: Send + Sync {
    fn poll(
        &self,
        cx: &mut Context<'_>,
        dead: &mut Dead,
        completed: &mut Option<Listener>,
    ) -> Poll<Option<O>>;
    fn close_receiver(&self);
}

struct Shared<S, I, O, F, Role> {
    handle: AktorCrossCore<S, Role, ()>,
    slot: Lock<Slot<I, O>>,
    function: Lock<Option<F>>,
    operation: AktorOperation,
}

struct LatestJob<S, I, O, F, Role> {
    shared: Arc<Shared<S, I, O, F, Role>>,
    finished: Cell<bool>,
}
impl<S, I, O, F, Role> Drop for LatestJob<S, I, O, F, Role> {
    fn drop(&mut self) {
        if self.finished.get() {
            return;
        }

        let discarded = lock::with(&self.shared.slot, |slot| {
            if !slot.in_flight() {
                return None;
            }

            slot.loss_reported |= slot.pending.is_some();
            Some(slot.fail(()))
        });

        let Some(lost) = discarded else {
            return;
        };

        let status = &self.shared.handle.inner.status;
        if lost.0.is_some() {
            status.record_lost_input(self.shared.operation, true);
        }

        let discard = |(pending, output, wake)| {
            status.wake_one(wake);
            drop(keep_during(output, || drop(pending)));
        };

        #[cfg(feature = "std")]
        panic::run_each([lost], discard, |payload| status.secondary(payload));
        #[cfg(not(feature = "std"))]
        discard(lost);
    }
}

impl<S: 'static, I: Send + 'static, O: Send + 'static, F, Role: 'static> Input<I>
    for Arc<Shared<S, I, O, F, Role>>
where
    F: Body<S, I, O> + Clone,
{
    fn send(&self, input: I) {
        let result = lock::with(&self.slot, |slot| {
            lock::with(&self.handle.inner.queue, |queue| {
                if !queue.open || slot.failed.is_some() {
                    let loss_reported = core::mem::replace(&mut slot.loss_reported, true);
                    return Err((input, slot.failed.is_some(), loss_reported));
                }

                let old = slot.replace(input);
                if old.0.is_some() {
                    return Ok((old, StoredWaker::default()));
                }

                queue.calls.services.push_back(Message {
                    operation: self.operation,
                    job: Box::new(LatestJob {
                        shared: self.clone(),
                        finished: Cell::new(false),
                    }),
                });
                Ok((old, queue.wake_idle()))
            })
        });

        let status = &self.handle.inner.status;
        match result {
            Ok((old, wake)) => {
                status.wake_one(wake);
                drop(old);
            }
            Err((input, stopped, loss_reported)) => {
                if status.is_complete()
                    || (!loss_reported && !status.record_lost_input(self.operation, stopped))
                {
                    status.late_call(self.operation);
                }
                drop(input);
            }
        }
    }

    fn clone_sender(&self) {
        lock::with(&self.slot, |slot| slot.senders += 1);
    }

    fn close_sender(&self) {
        let wake = lock::with(&self.slot, Slot::close_sender);
        self.handle.inner.status.wake_one(wake);
    }
}
impl<S, I: Send, O: Send, F: Send, Role> Output<O> for Arc<Shared<S, I, O, F, Role>> {
    fn poll(
        &self,
        cx: &mut Context<'_>,
        dead: &mut Dead,
        completed: &mut Option<Listener>,
    ) -> Poll<Option<O>> {
        let Some(listener) = completed else {
            return Poll::Ready(None);
        };
        listener.register(cx);

        let mut replacement = StoredWaker::of(cx);
        let owner = lock::with(&self.handle.inner.status.state, |state| {
            match &state.completed {
                None => Owner::Running,
                Some(_) if state.stopped => Owner::Lost,
                Some(_) => Owner::Closed,
            }
        });

        let read = lock::with(&self.slot, |slot| {
            let read = slot.poll(owner, &mut replacement);
            if let Poll::Ready(Read::Lost) = &read {
                slot.failed = Some(());
            }
            read
        });

        match read {
            Poll::Ready(Read::Value(value)) => Poll::Ready(Some(value)),
            Poll::Ready(Read::Closed) => {
                *completed = None;
                Poll::Ready(None)
            }
            Poll::Ready(Read::Lost) => dead.pending(cx),
            Poll::Pending => Poll::Pending,
        }
    }

    fn close_receiver(&self) {
        drop(lock::with(&self.slot, Slot::close_receiver));
    }
}

impl<S: 'static, I: Send + 'static, O: Send + 'static, F, Role: 'static> Job
    for LatestJob<S, I, O, F, Role>
where
    F: Body<S, I, O> + Clone,
{
    fn run<'a>(
        &'a self,
        state: &'a mut dyn Any,
        hooks: &'a mut CallHooks<dyn Any>,
        operation: AktorOperation,
    ) -> LocalFuture<'a, ()> {
        Box::pin(async move {
            let Some(input) = lock::with(&self.shared.slot, Slot::begin) else {
                self.finished.set(true);
                return;
            };

            let Some(function) = lock::with(&self.shared.function, Option::take) else {
                crate::message::consumed()
            };
            let (input, next) = keep_during(input, || {
                #[cfg(feature = "std")]
                let next = crate::panic::catch(|| function.clone());
                #[cfg(not(feature = "std"))]
                let next = function.clone();

                let previous = lock::with(&self.shared.function, |slot| slot.replace(function));
                drop(previous);

                #[cfg(feature = "std")]
                let next = next.unwrap_or_else(|payload| crate::panic::resume(payload));
                next
            });
            let call = Packed::new(input, next.kept());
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

        let (discarded, wake) = lock::with(&self.shared.slot, |slot| slot.finish(Some(output)));

        self.shared.handle.inner.status.wake_one(wake);
        drop(discarded);
    }
}

impl<
    S: 'static,
    I: Send + 'static,
    O: Send + 'static,
    Role: 'static,
    Member: Copy + Send + Sync + 'static,
> Session<S, I, O, Role> for &AktorCrossCore<S, Role, Member>
{
    type Sender = AktorCrossCoreLatestSender<I>;
    type Results = AktorCrossCoreLatestResults<O>;

    fn open<F>(self, operation: AktorOperation, function: F) -> (Self::Sender, Self::Results)
    where
        F: Body<S, I, O> + Clone,
    {
        let shared = Arc::new(Shared {
            handle: self.with_membership::<S, Role, _>(()),
            slot: lock::new(Slot::new()),
            function: lock::new(Some(function)),
            operation,
        });

        (
            AktorCrossCoreLatestSender {
                input: Arc::from(Box::new(shared.clone()) as Box<dyn Input<I> + Send + Sync>),
            },
            AktorCrossCoreLatestResults {
                completed: Some(Event::listen(&shared.handle.inner.status.changed)),
                output: Box::new(shared),
                dead: Dead::new(operation),
            },
        )
    }
}
impl<
    S: 'static,
    I: Send + 'static,
    O: Send + 'static,
    Role: 'static,
    Wire,
    Member: Copy + Send + Sync + 'static,
> TypedSession<S, I, O, OwnedState<S>, Role, Wire> for &AktorCrossCore<S, Role, Member>
{
    type Sender<F, Fut> = AktorCrossCoreLatestSender<I>;
    type Results = AktorCrossCoreLatestResults<O>;

    #[inline(always)]
    fn session<F, Fut>(
        self,
        operation: AktorOperation,
        function: F,
    ) -> (Self::Sender<F, Fut>, Self::Results)
    where
        F: Body<S, I, O> + Clone,
    {
        Session::open(self, operation, function)
    }
}

shows! {
    [I] AktorCrossCoreLatestSender<I>;
}
#[cfg(feature = "std")]
shows! {
    [O] AktorCrossCoreLatestResults<O> (results => call: results.dead.call());
}
#[cfg(not(feature = "std"))]
shows! {
    [O] AktorCrossCoreLatestResults<O>;
}
