use super::*;
use crate::{
    dispatch::OwnedState,
    latest::{SendLatest, Session, TypedSession},
};
use core::{
    future::{Future, poll_fn},
    ops::AsyncFnOnce,
    pin::Pin,
    task::{Context, Poll},
};

pub struct AktorCrossCoreLatestSender<I> {
    input: Arc<dyn Input<I>>,
}
impl<I> Clone for AktorCrossCoreLatestSender<I> {
    fn clone(&self) -> Self {
        self.input.clone_sender();
        Self {
            input: self.input.clone(),
        }
    }
}
impl<I> Drop for AktorCrossCoreLatestSender<I> {
    fn drop(&mut self) {
        self.input.close_sender();
    }
}
impl<I> SendLatest<I> for AktorCrossCoreLatestSender<I> {
    fn send(&self, input: I) {
        self.input.send(input);
    }
}
impl<I> AktorCrossCoreLatestSender<I> {
    pub fn send(&self, input: I) {
        self.input.send(input);
    }
}

pub struct AktorCrossCoreLatestResults<O> {
    output: Box<dyn Output<O>>,
    ended: bool,
    status: Arc<Status>,
    changed: Listener,
    completed: Listener,
}
impl<O> AktorCrossCoreLatestResults<O> {
    pub async fn next(
        &mut self,
    ) -> Option<Result<O, (crate::delivery::AktorDeliveryError, alloc::string::String)>> {
        poll_fn(|cx| self.poll(cx)).await
    }

    fn poll(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<O, (crate::delivery::AktorDeliveryError, alloc::string::String)>>> {
        if self.ended {
            return Poll::Ready(None);
        }
        self.changed.register(cx);
        self.completed.register(cx);

        let state = self.status.state.lock(|state| {
            let state = state.borrow();
            state.completed.as_ref().map(Result::is_err)
        });

        match self.output.poll(state) {
            Ok(Poll::Ready(None)) => {
                self.ended = true;
                Poll::Ready(None)
            }
            Ok(output) => output.map(|item| item.map(Ok)),
            Err(outcome) => {
                self.ended = true;
                let error = crate::Delivery::reported(outcome.as_ref());
                Poll::Ready(Some(Err(error)))
            }
        }
    }
}
impl<O> futures_core::Stream for AktorCrossCoreLatestResults<O> {
    type Item = Result<O, (crate::delivery::AktorDeliveryError, alloc::string::String)>;
    fn poll_next(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<O, (crate::delivery::AktorDeliveryError, alloc::string::String)>>> {
        self.get_mut().poll(cx)
    }
}
impl<O> Drop for AktorCrossCoreLatestResults<O> {
    fn drop(&mut self) {
        self.output.close_receiver();
    }
}

trait Input<I>: Send + Sync {
    fn send(&self, input: I);
    fn clone_sender(&self);
    fn close_sender(&self);
}
trait Output<O>: Send + Sync {
    fn poll(&self, completed: Option<bool>) -> Result<Poll<Option<O>>, Option<crate::Delivery>>;
    fn close_receiver(&self);
}

struct Shared<S, I, O, F, Role> {
    handle: AktorCrossCore<S, Role, ()>,
    slot: Lock<Slot<I, O>>,
    function: Lock<Option<F>>,
    changed: Arc<Event>,
    operation: AktorOperation,
    this: Weak<Self>,
}

struct Slot<I, O> {
    pending: Option<I>,
    output: Option<O>,
    scheduled: bool,
    running: bool,
    senders: usize,
    discard_output: bool,
    failed: Option<Option<crate::Delivery>>,
}

type Scheduled<S, I> = Option<Result<Option<Waker>, (Message<S>, Option<I>)>>;

struct LatestJob<S, I, O, F, Role> {
    shared: Arc<Shared<S, I, O, F, Role>>,
    finished: bool,
}
impl<S, I, O, F, Role> Drop for LatestJob<S, I, O, F, Role> {
    fn drop(&mut self) {
        if self.finished {
            return;
        }

        let discarded = self.shared.slot.lock(|slot| {
            let mut slot = slot.borrow_mut();

            if !slot.scheduled && !slot.running {
                return None;
            }

            slot.failed = Some(
                self.shared
                    .handle
                    .inner
                    .status
                    .state
                    .lock(|s| s.borrow().lost.clone()),
            );
            slot.scheduled = false;
            slot.running = false;
            Some((slot.pending.take(), slot.output.take()))
        });

        if discarded.is_none() {
            return;
        }

        drop(discarded);
        self.shared.handle.inner.status.wake(&self.shared.changed);
    }
}

impl<S: 'static, I: Send + 'static, O: Send + 'static, F, Role: 'static> Shared<S, I, O, F, Role>
where
    F: for<'s> AsyncFnOnce(&'s mut S, I) -> O + Clone + Send + 'static,
{
    fn schedule(&self, slot: &mut Slot<I, O>) -> Scheduled<S, I> {
        if slot.scheduled || slot.running || slot.failed.is_some() || slot.pending.is_none() {
            return None;
        }

        let this = self.this.upgrade()?;
        let message = Message {
            operation: self.operation,
            job: Box::new(LatestJob {
                shared: this,
                finished: false,
            }),
        };
        let committed = self.handle.inner.commit_service(message);

        slot.scheduled = committed.is_ok();
        Some(match committed {
            Ok(wake) => Ok(wake),
            Err(message) => Err((message, slot.pending.take())),
        })
    }

    fn publish(&self, committed: Scheduled<S, I>) {
        match committed {
            Some(Ok(Some(wake))) => self.handle.inner.status.wake_one(wake),
            Some(Err(refused)) => drop(refused),
            Some(Ok(None)) | None => {}
        }

        self.handle.inner.status.wake(&self.changed);
    }
}

impl<S: 'static, I: Send + 'static, O: Send + 'static, F, Role: 'static> Input<I>
    for Arc<Shared<S, I, O, F, Role>>
where
    F: for<'s> AsyncFnOnce(&'s mut S, I) -> O + Clone + Send + 'static,
{
    fn send(&self, input: I) {
        let mut input = Some(input);
        let transition = self.slot.lock(|slot| {
            let mut slot = slot.borrow_mut();

            if slot.failed.is_some() || !self.handle.inner.queue.lock(|queue| queue.borrow().open) {
                return None;
            }

            let old = (
                core::mem::replace(&mut slot.pending, input.take()),
                slot.output.take(),
            );

            Some((old, self.schedule(&mut slot)))
        });

        drop(input);

        if let Some((old, committed)) = transition {
            self.publish(committed);
            drop(old);
        }
    }

    fn clone_sender(&self) {
        self.slot.lock(|slot| slot.borrow_mut().senders += 1);
    }

    fn close_sender(&self) {
        self.slot.lock(|slot| slot.borrow_mut().senders -= 1);
        self.handle.inner.status.wake(&self.changed);
    }
}
impl<S, I: Send, O: Send, F: Send, Role> Output<O> for Arc<Shared<S, I, O, F, Role>> {
    fn poll(&self, completed: Option<bool>) -> Result<Poll<Option<O>>, Option<crate::Delivery>> {
        self.slot.lock(|slot| {
            let mut slot = slot.borrow_mut();

            if let Some(failure) = &mut slot.failed {
                return Err(failure.take());
            }

            if let Some(output) = slot.output.take() {
                return Ok(Poll::Ready(Some(output)));
            }

            if completed == Some(true) {
                return Err(self.handle.inner.status.state.lock(|s| {
                    let state = s.borrow();
                    state
                        .lost
                        .clone()
                        .or_else(|| state.returned.first().cloned())
                }));
            }

            if (completed.is_some() || slot.senders == 0)
                && slot.pending.is_none()
                && !slot.scheduled
                && !slot.running
            {
                return Ok(Poll::Ready(None));
            }

            Ok(Poll::Pending)
        })
    }

    fn close_receiver(&self) {
        let discarded = self.slot.lock(|slot| {
            let mut slot = slot.borrow_mut();
            slot.discard_output = true;
            slot.output.take()
        });

        drop(discarded);
    }
}

impl<S: 'static, I: Send + 'static, O: Send + 'static, F, Role: 'static> Job<S>
    for LatestJob<S, I, O, F, Role>
where
    F: for<'s> AsyncFnOnce(&'s mut S, I) -> O + Clone + Send + 'static,
{
    fn run<'a>(
        &'a mut self,
        state: &'a mut S,
        hooks: &'a mut CallHooks<S>,
        operation: AktorOperation,
    ) -> LocalFuture<'a, ()> {
        Box::pin(async move {
            let request = self.shared.slot.lock(|slot| {
                let mut slot = slot.borrow_mut();

                slot.scheduled = false;

                let input = slot.pending.take()?;

                slot.running = true;
                Some(input)
            });

            let Some(input) = request else {
                self.finished = true;
                return;
            };
            let function = self
                .shared
                .function
                .lock(|function| function.borrow_mut().take());
            let Some(function) = function else {
                crate::message::consumed()
            };
            let (input, next) = crate::local::hooks::keep_during(input, || function.clone());

            self.shared
                .function
                .lock(|slot| *slot.borrow_mut() = Some(function));
            let (next, input) = hooks.before_call(state, operation, next, input);

            let output = next(state, input).await;

            let output = hooks.after_call(state, operation, output);
            self.finished = true;

            let (discarded, committed) = self.shared.slot.lock(|slot| {
                let mut slot = slot.borrow_mut();

                slot.running = false;

                if slot.pending.is_some() {
                    return (Some(output), self.shared.schedule(&mut slot));
                }

                if slot.discard_output {
                    (Some(output), None)
                } else {
                    (slot.output.replace(output), None)
                }
            });

            self.shared.publish(committed);
            drop(discarded);
        })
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

    fn session<F>(self, operation: AktorOperation, function: F) -> (Self::Sender, Self::Results)
    where
        F: for<'s> AsyncFnOnce(&'s mut S, I) -> O + Clone + Send + 'static,
    {
        let shared = Arc::new_cyclic(|this| Shared {
            handle: self.with_membership(()),
            slot: Mutex::new(RefCell::new(Slot {
                pending: None,
                output: None,
                scheduled: false,
                running: false,
                senders: 1,
                discard_output: false,
                failed: None,
            })),
            function: Mutex::new(RefCell::new(Some(function))),
            changed: Arc::new(Event::default()),
            operation,
            this: this.clone(),
        });

        (
            AktorCrossCoreLatestSender {
                input: Arc::from(Box::new(shared.clone()) as Box<dyn Input<I>>),
            },
            AktorCrossCoreLatestResults {
                changed: Event::listen(&shared.changed),
                completed: Event::listen(&shared.handle.inner.status.changed),
                status: shared.handle.inner.status.clone(),
                output: Box::new(shared),
                ended: false,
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
    type Sender<Fut> = AktorCrossCoreLatestSender<I>;
    type Results = AktorCrossCoreLatestResults<O>;

    fn session<F, Fut>(
        self,
        operation: AktorOperation,
        function: F,
        _: fn(OwnedState<S>, I) -> Fut,
    ) -> (Self::Sender<Fut>, Self::Results)
    where
        F: for<'s> AsyncFnOnce(&'s mut S, I) -> O + Clone + Send + 'static,
        Fut: Future<Output = (OwnedState<S>, O)>,
    {
        Session::session(self, operation, function)
    }
}
