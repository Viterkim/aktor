use super::{
    HandleInner, Phase,
    lock::{Mutex, MutexGuard, lock},
};
use crate::{delivery::RemoteOutcome, latest::SendLatest, operation::AktorOperation};
use core::{
    future::{Future, poll_fn},
    pin::Pin,
    task::{Context, Poll, Waker},
};
use futures_util::Stream;
use std::sync::{Arc, OnceLock, Weak};

pub struct AktorLatestSender<I> {
    input: Arc<dyn Input<I>>,
}

pub struct AktorLatestResults<O> {
    source: ResultsSource<O>,
}

enum ResultsSource<O> {
    Session(SessionResults<O>),
    #[cfg(aktor_dedicated)]
    Runner(Pin<Box<dyn Stream<Item = O> + Send>>),
}

struct SessionResults<O> {
    failure: Option<crate::queue::CallLoss>,
    dead: crate::turn::DeadCall,
    output: Arc<dyn Output<O>>,
}

trait Input<I>: Send + Sync {
    fn send(&self, input: I);
    fn clone_sender(&self);
    fn close_sender(&self);
}

trait Output<O>: Send + Sync {
    fn poll(
        &self,
        cx: &mut Context<'_>,
        runner_closed: Option<bool>,
    ) -> Poll<Option<Result<O, crate::queue::CallLoss>>>;
    fn close_receiver(&self);
    #[cfg(aktor_dedicated)]
    fn admission(&self) -> &super::Admission;
}

pub struct Session<M, I, O> {
    handle: Arc<HandleInner<M>>,
    state: Mutex<Slot<I, O>>,
    pub operation: AktorOperation,
    message: OnceLock<Maker<M, I, O>>,
    this: Weak<Self>,
    phase_callback: Arc<dyn Fn(Phase) -> bool + Send + Sync>,
}

struct Slot<I, O> {
    pending: Option<I>,
    output: Option<O>,
    scheduled: bool,
    running: bool,
    senders: usize,
    discard_output: bool,
    ended: bool,
    failed: Option<crate::queue::CallLoss>,
    owner_finished: bool,
    closing: Option<Pin<Box<dyn Future<Output = ()> + Send>>>,
    wake: Option<Waker>,
}

type Maker<M, I, O> = Box<dyn Fn(Arc<Session<M, I, O>>) -> M + Send + Sync>;

#[cfg(test)]
std::thread_local! {
    pub static SERVICE_GATE: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const { std::cell::RefCell::new(None) };
}

impl<M, I, O> Session<M, I, O>
where
    M: Send + 'static,
    I: Send + 'static,
    O: Send + 'static,
{
    pub fn open(
        handle: Arc<HandleInner<M>>,
        operation: AktorOperation,
        message: Option<Maker<M, I, O>>,
    ) -> (Arc<Self>, AktorLatestSender<I>, AktorLatestResults<O>) {
        let session = Arc::new_cyclic(|this: &Weak<Self>| {
            let weak = this.clone();

            Self {
                handle,
                state: Mutex::new(Slot {
                    pending: None,
                    output: None,
                    scheduled: false,
                    running: false,
                    senders: 1,
                    discard_output: false,
                    ended: false,
                    failed: None,
                    owner_finished: false,
                    closing: None,
                    wake: None,
                }),
                operation,
                message: message.map(OnceLock::from).unwrap_or_default(),
                this: this.clone(),
                phase_callback: Arc::new(move |_| {
                    weak.upgrade().is_some_and(|session| {
                        session.change();
                        true
                    })
                }),
            }
        });

        session
            .handle
            .admission
            .register_session(session.phase_callback.clone());

        (
            session.clone(),
            AktorLatestSender {
                input: session.clone(),
            },
            AktorLatestResults {
                source: ResultsSource::Session(SessionResults {
                    output: session,
                    failure: None,
                    dead: Default::default(),
                }),
            },
        )
    }

    #[cfg(any(all(feature = "tokio", not(target_family = "wasm")), feature = "bevy"))]
    pub fn message(&self, message: impl FnOnce() -> Maker<M, I, O>) {
        if self.message.get().is_none() {
            // Racing first sends must not park the page in OnceLock.
            let _slot = lock(&self.state);
            self.message.get_or_init(message);
        }
    }

    fn schedule(&self, mut slot: MutexGuard<'_, Slot<I, O>>, draining: bool) {
        if slot.scheduled || slot.running {
            return;
        }

        let (Some(this), Some(message)) = (self.this.upgrade(), self.message.get()) else {
            return;
        };

        slot.scheduled = true;
        let publication = self.handle.sender.commit_service(message(this), draining);

        let mut dropped = None;
        let wake = if publication.is_err() {
            slot.scheduled = false;
            dropped = slot.pending.take();

            if draining || !self.handle.admission.calls_closed() {
                slot.failed = Some((
                    RemoteOutcome::Discarded,
                    self.handle.admission.lost.get().cloned(),
                ));
            }

            slot.wake.take()
        } else {
            None
        };

        drop(slot);
        drop(dropped);

        #[cfg(test)]
        if let Some(gate) = SERVICE_GATE.with(|gate| gate.borrow_mut().take()) {
            gate();
        }

        match publication {
            Ok(ready) => ready.wake(),
            Err(message) => drop(message),
        }

        if let Some(wake) = wake {
            wake.wake();
        }
    }

    fn change(&self) {
        let mut slot = lock(&self.state);

        let wake = slot.wake.take();

        drop(slot);

        if let Some(wake) = wake {
            wake.wake();
        }
    }

    pub fn begin(&self) -> Option<I> {
        let mut slot = lock(&self.state);

        slot.scheduled = false;

        if slot.ended || slot.failed.is_some() {
            return None;
        }

        let input = slot.pending.take()?;

        slot.running = true;
        Some(input)
    }

    pub fn end(&self, output: O) {
        let mut slot = lock(&self.state);
        slot.running = false;

        if slot.ended || slot.failed.is_some() {
            return;
        }

        if slot.pending.is_some() {
            self.schedule(slot, true);
            return;
        }

        if slot.discard_output {
            return;
        }

        let discarded = slot.output.replace(output);
        let wake = slot.wake.take();

        drop(slot);
        drop(discarded);

        if let Some(wake) = wake {
            wake.wake();
        }
    }
}

impl<M, I, O> Session<M, I, O> {
    pub fn lost(&self) {
        let mut slot = lock(&self.state);

        if !slot.scheduled && !slot.running {
            return;
        }

        slot.failed = Some((
            if slot.running {
                RemoteOutcome::OutcomeUnknown
            } else {
                RemoteOutcome::Discarded
            },
            self.handle.admission.lost.get().cloned(),
        ));
        slot.scheduled = false;
        slot.running = false;

        let pending = slot.pending.take();
        let output = slot.output.take();
        let wake = slot.wake.take();

        drop(slot);
        drop(pending);
        drop(output);

        if let Some(wake) = wake {
            wake.wake();
        }
    }
}

impl<M, I, O> Input<I> for Session<M, I, O>
where
    M: Send + 'static,
    I: Send + 'static,
    O: Send + 'static,
{
    fn send(&self, input: I) {
        if self.handle.admission.calls_closed() {
            return;
        }

        let mut slot = lock(&self.state);

        if slot.ended || slot.failed.is_some() || self.handle.admission.calls_closed() {
            return;
        }

        let previous = slot.pending.replace(input);
        let unread = slot.output.take();

        self.schedule(slot, false);
        drop(previous);
        drop(unread);
    }

    fn clone_sender(&self) {
        lock(&self.state).senders += 1;
    }

    fn close_sender(&self) {
        let mut slot = lock(&self.state);

        slot.senders = slot.senders.saturating_sub(1);

        let wake = slot.wake.take();

        drop(slot);

        if let Some(wake) = wake {
            wake.wake();
        }
    }
}

impl<M, I, O> Output<O> for Session<M, I, O>
where
    M: Send + 'static,
    I: Send + 'static,
    O: Send + 'static,
{
    fn poll(
        &self,
        cx: &mut Context<'_>,
        runner_closed: Option<bool>,
    ) -> Poll<Option<Result<O, crate::queue::CallLoss>>> {
        let replacement = cx.waker().clone();
        let mut slot = lock(&self.state);

        if slot.ended {
            return Poll::Ready(None);
        }

        if !slot.owner_finished && slot.output.is_none() && slot.failed.is_none() {
            let mut closing = slot.closing.take().unwrap_or_else(|| {
                let mut finished = self.handle.finished.clone();

                Box::pin(async move {
                    let _ = finished.changed().await;
                })
            });

            drop(slot);

            let result = closing.as_mut().poll(cx);

            slot = lock(&self.state);

            if result.is_pending() {
                slot.closing = Some(closing);
            } else {
                slot.owner_finished = true;
                drop(slot);
                drop(closing);
                slot = lock(&self.state);
            }
        }

        if slot.failed.is_none()
            && let Some(output) = slot.output.take()
        {
            return Poll::Ready(Some(Ok(output)));
        }

        let in_flight = slot.pending.is_some() || slot.running || slot.scheduled;
        let runner_ended = runner_closed.is_some_and(|closed| closed || slot.owner_finished);
        let lost = slot.failed.take().or_else(|| {
            ((runner_ended && (slot.senders != 0 || in_flight))
                || (slot.owner_finished
                    && (*self.handle.finished.borrow() || !self.handle.admission.calls_closed())))
            .then(|| {
                (
                    RemoteOutcome::OutcomeUnknown,
                    self.handle.admission.terminal.get().cloned(),
                )
            })
        });
        if let Some(outcome) = lost {
            slot.ended = true;
            let pending = slot.pending.take();

            drop(slot);
            drop(pending);
            return Poll::Ready(Some(Err(outcome)));
        }

        if (slot.senders == 0 || slot.owner_finished) && !in_flight {
            slot.ended = true;
            return Poll::Ready(None);
        }

        let previous = slot.wake.replace(replacement);

        drop(slot);
        drop(previous);
        Poll::Pending
    }

    #[cfg(aktor_dedicated)]
    fn admission(&self) -> &super::Admission {
        &self.handle.admission
    }

    fn close_receiver(&self) {
        let mut slot = lock(&self.state);

        slot.discard_output = true;

        let output = slot.output.take();
        let wake = slot.wake.take();
        let closing = slot.closing.take();

        drop(slot);
        drop(output);
        drop(wake);
        drop(closing);
    }
}

impl<I> Clone for AktorLatestSender<I> {
    fn clone(&self) -> Self {
        self.input.clone_sender();

        Self {
            input: self.input.clone(),
        }
    }
}
impl<I> Drop for AktorLatestSender<I> {
    fn drop(&mut self) {
        self.input.close_sender();
    }
}
impl<I> SendLatest<I> for AktorLatestSender<I> {
    fn send(&self, input: I) {
        self.input.send(input);
    }
}

#[cfg(aktor_dedicated)]
pub fn runner_results<O>(stream: Pin<Box<dyn Stream<Item = O> + Send>>) -> AktorLatestResults<O> {
    AktorLatestResults {
        source: ResultsSource::Runner(stream),
    }
}

impl<O> AktorLatestResults<O> {
    #[cfg(all(feature = "remote", unix, not(target_family = "wasm")))]
    pub async fn forward(&mut self) -> Option<Result<O, crate::message::ForwardError>> {
        let result = match &mut self.source {
            ResultsSource::Session(session) => match session.failure.take() {
                Some(error) => Some(Err(error)),
                None => poll_fn(|cx| session.output.poll(cx, None)).await,
            },
            #[cfg(aktor_dedicated)]
            ResultsSource::Runner(stream) => {
                return poll_fn(|cx| stream.as_mut().poll_next(cx)).await.map(Ok);
            }
        };
        result.map(|result| result.map_err(crate::queue::forward))
    }

    pub async fn next(&mut self) -> Option<O> {
        match &mut self.source {
            ResultsSource::Session(session) => {
                let mut dead = crate::turn::DeadCall::default();
                poll_fn(|cx| {
                    SessionResults::poll(&*session.output, &mut session.failure, &mut dead, cx)
                })
                .await
            }
            #[cfg(aktor_dedicated)]
            ResultsSource::Runner(stream) => poll_fn(|cx| stream.as_mut().poll_next(cx)).await,
        }
    }
}

impl<O> SessionResults<O> {
    fn poll(
        output: &dyn Output<O>,
        failure: &mut Option<crate::queue::CallLoss>,
        dead: &mut crate::turn::DeadCall,
        cx: &mut Context<'_>,
    ) -> Poll<Option<O>> {
        let lost = |dead: &mut crate::turn::DeadCall, cx: &mut Context<'_>| {
            #[cfg(aktor_dedicated)]
            {
                dead.pending_in_group(cx, output.admission().runner())
            }
            #[cfg(not(aktor_dedicated))]
            {
                dead.pending(cx)
            }
        };
        if failure.is_some() {
            return lost(dead, cx);
        }

        #[cfg(aktor_dedicated)]
        let runner_closed = output
            .admission()
            .runner()
            .map(|(group, _)| dead.runner_closed(cx, group));
        #[cfg(not(aktor_dedicated))]
        let runner_closed = None;

        match output.poll(cx, runner_closed) {
            Poll::Ready(Some(Ok(value))) => Poll::Ready(Some(value)),
            Poll::Ready(Some(Err(error))) => {
                *failure = Some(error);
                lost(dead, cx)
            }
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }
}
impl<O> Stream for AktorLatestResults<O> {
    type Item = O;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<O>> {
        match &mut self.get_mut().source {
            ResultsSource::Session(session) => SessionResults::poll(
                &*session.output,
                &mut session.failure,
                &mut session.dead,
                cx,
            ),
            #[cfg(aktor_dedicated)]
            ResultsSource::Runner(stream) => stream.as_mut().poll_next(cx),
        }
    }
}
impl<O> Drop for SessionResults<O> {
    fn drop(&mut self) {
        self.output.close_receiver();
    }
}
