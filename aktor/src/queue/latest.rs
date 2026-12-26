use super::{CallLoss, HandleInner, Phase};
use crate::latest::slot::{Input, Owner, Read, Slot, sender};
use crate::lock::{Mutex, MutexGuard, SetOnce, lock};
use crate::{
    AktorFailureInput, delivery::AktorDeliveryOutcome, group::watch, operation::AktorOperation,
    panic::keep_during, report::LastInputLost, waker::Theirs,
};
use core::{
    future::poll_fn,
    pin::Pin,
    task::{Context, Poll},
};
use er::*;
use futures_util::Stream;
use std::sync::{Arc, Weak};

pub struct AktorLatestSender<I> {
    input: Arc<dyn Input<I> + Send + Sync>,
}
sender!(AktorLatestSender);

pub struct AktorLatestResults<O> {
    source: ResultsSource<O>,
}

enum ResultsSource<O> {
    Session(SessionResults<O>, crate::turn::DeadCall),
    #[cfg(aktor_threads)]
    Runner(Pin<Box<dyn Stream<Item = O> + Send>>),
}

struct SessionResults<O> {
    failure: Option<CallLoss>,
    #[cfg(aktor_remote)]
    over: bool,
    finished: Option<watch::Receiver<bool>>,
    output: Arc<dyn Output<O>>,
}

trait Output<O>: Send + Sync {
    fn poll(
        &self,
        cx: &mut Context<'_>,
        runner_closed: Option<bool>,
        waiting: &mut Option<watch::Receiver<bool>>,
    ) -> Poll<Option<Result<O, CallLoss>>>;
    fn close_receiver(&self);
    #[cfg(all(aktor_remote, aktor_dedicated))]
    fn cancel(&self) -> bool;
    #[cfg(any(aktor_remote, aktor_threads))]
    fn admission(&self) -> &super::Admission;
}

pub struct Session<M, I, O> {
    handle: Arc<HandleInner<M>>,
    state: Mutex<State<I, O>>,
    pub operation: AktorOperation,
    message: SetOnce<Maker<M, I, O>>,
    this: Weak<Self>,
    phase_callback: Arc<dyn Fn(Phase) + Send + Sync>,
}

struct State<I, O> {
    slot: Slot<I, O, CallLoss>,
    left_behind: bool,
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
                state: Mutex::new(State {
                    slot: Slot::new(),
                    left_behind: false,
                }),
                operation,
                message: message.map(SetOnce::from).unwrap_or_default(),
                this: this.clone(),
                phase_callback: Arc::new(move |phase| {
                    if let Some(session) = weak.upgrade() {
                        match phase {
                            Phase::Running | Phase::Closing => session.change(),
                            Phase::LeftBehind => session.left_behind(),
                        }
                    }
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
                source: ResultsSource::Session(
                    SessionResults {
                        output: session,
                        failure: None,
                        #[cfg(aktor_remote)]
                        over: false,
                        finished: None,
                    },
                    crate::turn::DeadCall::new(operation),
                ),
            },
        )
    }

    #[cfg(aktor_task)]
    pub fn message(&self, message: impl FnOnce() -> Maker<M, I, O>) {
        self.message.get_or_init(message);
    }

    fn schedule(&self, mut state: MutexGuard<'_, State<I, O>>) -> Option<I> {
        let (Some(this), Some(message)) = (self.this.upgrade(), self.message.get()) else {
            return None;
        };

        let draining = state.slot.running;
        let publication = self.handle.sender.commit_service(message(this), draining);

        let mut refused = None;
        let wake = if publication.is_err() {
            refused = state.slot.pending.take();

            if draining || !self.handle.admission.calls_closed() {
                let crash = self.handle.admission.lost.get().cloned();
                state.slot.failed = Some((AktorDeliveryOutcome::NeverRan, crash));
            } else {
                state.slot.refused = true;
            }

            state.slot.wake.take()
        } else {
            Theirs::default()
        };

        drop(state);

        #[cfg(test)]
        if let Some(gate) = SERVICE_GATE.with(|gate| gate.borrow_mut().take()) {
            gate();
        }

        match publication {
            Ok(ready) => ready.wake(&self.handle.admission),
            Err(message) => drop(message),
        }

        self.wake(wake);
        if refused.is_some() {
            self.never_ran();
        }
        refused
    }

    fn change(&self) {
        let wake = lock(&self.state).slot.wake.take();
        self.wake(wake);
    }

    pub fn begin(&self) -> Option<I> {
        let mut state = lock(&self.state);

        if state.slot.ended || state.slot.failed.is_some() {
            return None;
        }

        state.slot.begin()
    }

    pub fn end(&self, output: O) {
        let (discarded, wake) = lock(&self.state).slot.finish(Some(output));
        self.wake(wake);
        drop(discarded);
    }
}

impl<M, I, O> Session<M, I, O> {
    fn wake(&self, waker: Theirs) {
        waker.wake(|payload| self.handle.admission.caught(payload));
    }

    #[cold]
    fn never_ran(&self) {
        let admission = &self.handle.admission;
        let Some(owner) = admission.owner.get() else {
            return;
        };
        if owner.kill.late_call(&owner.name, self.operation) {
            return;
        }

        let mut state = lock(&self.state);
        let stopped =
            state.slot.failed.is_some() || state.left_behind || admission.lost.get().is_some();
        #[cfg(aktor_threads)]
        if !stopped && !state.slot.discard_output && admission.runner().is_some() {
            // Whoever reads the results hears `AktorRunnerEnded`.
            return;
        }
        if core::mem::replace(&mut state.slot.told, true) {
            return;
        }
        drop(state);

        if !stopped {
            owner.kill.late_input(&owner.name, self.operation);
            return;
        }
        let source = owner.source(self.operation.phase());
        let failure = AktorFailureInput::from_tree(er_new!(source, LastInputLost::stopped()));
        owner.kill.record_failure(failure, false, |_| {});
    }

    fn left_behind(&self) {
        let mut state = lock(&self.state);
        state.left_behind = true;
        let waits = state.slot.pending.is_some();
        drop(state);

        if waits {
            self.never_ran();
        }
    }

    pub fn lost(&self) {
        let mut state = lock(&self.state);

        if state.slot.ended || state.slot.failed.is_some() || !state.slot.in_flight() {
            return;
        }

        let outcome = if state.slot.running {
            AktorDeliveryOutcome::MayHaveRun
        } else {
            AktorDeliveryOutcome::NeverRan
        };
        let loss = (outcome, self.handle.admission.lost.get().cloned());
        let (pending, output, wake) = state.slot.fail(loss);

        drop(state);
        if pending.is_some() {
            self.never_ran();
        }
        self.wake(wake);
        drop(keep_during(output, || drop(pending)));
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
            lock(&self.state).slot.refused = true;
            self.never_ran();
            return;
        }

        let mut state = lock(&self.state);

        if state.slot.ended {
            return;
        }
        if state.slot.failed.is_some() {
            drop(state);
            self.never_ran();
            return;
        }

        if self.handle.admission.calls_closed() {
            state.slot.refused = true;
            drop(state);
            self.never_ran();
            return;
        }

        let (previous, unread) = state.slot.replace(input);
        if let Some(previous) = previous {
            drop(state);
            drop(previous);
            return;
        }

        // Schedule it now, even while a call runs. Waiting for the call would let a replacement session jump the queue.
        match self.schedule(state) {
            Some(refused) => drop(keep_during(unread, || drop(refused))),
            None => drop(unread),
        }
    }

    fn clone_sender(&self) {
        lock(&self.state).slot.senders += 1;
    }

    fn close_sender(&self) {
        let wake = lock(&self.state).slot.close_sender();
        self.wake(wake);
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
        waiting: &mut Option<watch::Receiver<bool>>,
    ) -> Poll<Option<Result<O, CallLoss>>> {
        let finished = waiting.take();
        let mut state = lock(&self.state);

        if state.slot.ended {
            return Poll::Ready(None);
        }
        if state.slot.failed.is_none()
            && let Some(output) = state.slot.output.take()
        {
            return Poll::Ready(Some(Ok(output)));
        }

        drop(state);

        let mut replacement = Theirs::of(cx);
        let mut finished = finished.unwrap_or_else(|| self.handle.finished.clone());
        let owner_finished = finished.poll_changed(cx).is_ready();
        let runner_ended = runner_closed.is_some_and(|closed| closed || owner_finished);
        let owner = if runner_ended
            || owner_finished && (*finished.borrow() || !self.handle.admission.calls_closed())
        {
            Owner::Lost
        } else if owner_finished {
            Owner::Closed
        } else {
            Owner::Running
        };

        let mut state = lock(&self.state);
        match state.slot.poll(owner, &mut replacement) {
            Poll::Ready(Read::Value(value)) => Poll::Ready(Some(Ok(value))),
            Poll::Ready(Read::Closed) => Poll::Ready(None),
            Poll::Ready(Read::Lost) => {
                let loss = state.slot.failed.take().unwrap_or_else(|| {
                    let outcome = if state.slot.in_flight() {
                        AktorDeliveryOutcome::MayHaveRun
                    } else {
                        AktorDeliveryOutcome::NeverRan
                    };
                    (outcome, self.handle.admission.terminal.get().cloned())
                });
                state.slot.ended = true;
                let pending = state.slot.pending.take();

                drop(state);
                drop(pending);
                Poll::Ready(Some(Err(loss)))
            }
            Poll::Pending => {
                *waiting = Some(finished);
                Poll::Pending
            }
        }
    }

    #[cfg(any(aktor_remote, aktor_threads))]
    fn admission(&self) -> &super::Admission {
        &self.handle.admission
    }

    #[cfg(all(aktor_remote, aktor_dedicated))]
    fn cancel(&self) -> bool {
        let mut state = lock(&self.state);

        state.slot.ended = true;

        let pending = state.slot.pending.take();

        drop(state);
        pending.is_some()
    }

    fn close_receiver(&self) {
        let discarded = lock(&self.state).slot.close_receiver();
        drop(discarded);
    }
}

#[cfg(aktor_threads)]
pub fn runner_results<O>(stream: Pin<Box<dyn Stream<Item = O> + Send>>) -> AktorLatestResults<O> {
    AktorLatestResults {
        source: ResultsSource::Runner(stream),
    }
}

// The input drops right here, but its entry is still in the actor's queue. The caller finds that by this address.
#[cfg(all(aktor_remote, aktor_dedicated))]
pub fn cancel<O>(results: &AktorLatestResults<O>) -> Option<*const ()> {
    match &results.source {
        ResultsSource::Session(session, _) => session
            .output
            .cancel()
            .then(|| Arc::as_ptr(&session.output).cast()),
        ResultsSource::Runner(_) => None,
    }
}

impl<O> AktorLatestResults<O> {
    #[cfg(aktor_remote)]
    pub async fn forward(&mut self) -> Option<Result<O, crate::message::ForwardError>> {
        let result = match &mut self.source {
            ResultsSource::Session(session, _) => poll_fn(|cx| session.poll_forward(cx)).await,
            #[cfg(aktor_threads)]
            ResultsSource::Runner(stream) => {
                return poll_fn(|cx| stream.as_mut().poll_next(cx)).await.map(Ok);
            }
        };
        result.map(|result| result.map_err(crate::queue::forward))
    }

    pub async fn next(&mut self) -> Option<O> {
        match &mut self.source {
            ResultsSource::Session(session, dead) => {
                let mut dead = dead.fresh();
                poll_fn(|cx| session.poll(&mut dead, cx)).await
            }
            #[cfg(aktor_threads)]
            ResultsSource::Runner(stream) => poll_fn(|cx| stream.as_mut().poll_next(cx)).await,
        }
    }
}

impl<O> SessionResults<O> {
    #[cfg(aktor_remote)]
    fn poll_forward(&mut self, cx: &mut Context<'_>) -> Poll<Option<Result<O, CallLoss>>> {
        if self.over {
            return Poll::Ready(None);
        }

        let result = match self.failure.take() {
            Some(error) => Some(Err(error)),
            None => core::task::ready!(self.output.poll(cx, None, &mut self.finished)),
        };

        // The server drops its sender when the actor stops, so a crash with nothing on its way looks like
        // a clean end here.
        let result = result.or_else(|| {
            let crash = self.output.admission().lost.get()?.clone();
            Some(Err((AktorDeliveryOutcome::NeverRan, Some(crash))))
        });

        self.over = !matches!(result, Some(Ok(_)));
        Poll::Ready(result)
    }

    fn poll(&mut self, dead: &mut crate::turn::DeadCall, cx: &mut Context<'_>) -> Poll<Option<O>> {
        #[cfg(aktor_threads)]
        let runner = self.output.admission().runner();
        let lost = |dead: &mut crate::turn::DeadCall, cx: &mut Context<'_>| {
            #[cfg(aktor_threads)]
            {
                dead.pending_in_group(cx, runner)
            }
            #[cfg(not(aktor_threads))]
            {
                dead.pending(cx)
            }
        };
        if self.failure.is_some() {
            return lost(dead, cx);
        }

        #[cfg(aktor_threads)]
        let runner_closed = runner.map(|(group, _)| dead.runner_closed(cx, group));
        #[cfg(not(aktor_threads))]
        let runner_closed = None;

        match self.output.poll(cx, runner_closed, &mut self.finished) {
            Poll::Ready(Some(Ok(value))) => Poll::Ready(Some(value)),
            Poll::Ready(Some(Err(error))) => {
                self.failure = Some(error);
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
            ResultsSource::Session(session, dead) => session.poll(dead, cx),
            #[cfg(aktor_threads)]
            ResultsSource::Runner(stream) => stream.as_mut().poll_next(cx),
        }
    }
}
impl<O> Drop for SessionResults<O> {
    fn drop(&mut self) {
        self.output.close_receiver();
    }
}

shows! {
    [I] AktorLatestSender<I>;
    [O] AktorLatestResults<O>;
}
