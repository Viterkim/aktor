use super::*;
use aktor::{call::RetryRequest, dispatch::RemoteCodec};
use futures_core::Stream;
use std::any::type_name;
use tokio::runtime::Handle;

impl<I> fmt::Debug for AktorRemoteLatestSender<I> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AktorRemoteLatestSender")
            .finish_non_exhaustive()
    }
}
impl<I> Clone for AktorRemoteLatestSender<I> {
    fn clone(&self) -> Self {
        self.input.clone_sender();
        Self {
            input: self.input.clone(),
        }
    }
}
impl<I> Drop for AktorRemoteLatestSender<I> {
    fn drop(&mut self) {
        self.input.close_sender();
    }
}
impl<I> SendLatest<I> for AktorRemoteLatestSender<I> {
    fn send(&self, input: I) {
        self.input.send(input);
    }
}
impl<I> InstallSender<I> for AktorRemoteLatestSender<I> {
    type Stored = Self;

    fn install(self) -> Self {
        self
    }
}

impl<I, O> AktorRemoteLatestResults<I, O> {
    pub async fn next(&mut self) -> Option<Result<O, (AktorDeliveryError, String)>> {
        poll_fn(|cx| Pin::new(&mut *self).poll_next(cx)).await
    }

    #[cfg(test)]
    pub async fn seen(&self, revision: u64) {
        self.shared
            .progress
            .subscribe()
            .wait_for(|progress| progress.seen >= revision)
            .await
            .unwrap();
    }
}

impl<I, O> fmt::Debug for AktorRemoteLatestResults<I, O> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AktorRemoteLatestResults")
            .field("operation", &self.operation.name)
            .finish_non_exhaustive()
    }
}

#[derive(Er)]
struct LatestCallErr {
    operation: &'static str,
}
fn delivery_result<O>(
    operation: AktorOperation,
    output: ErResult<O, LatestErr>,
) -> Result<O, (AktorDeliveryError, String)> {
    let error = match output {
        Ok(output) => return Ok(output),
        Err(error) => error,
    };
    let delivery = AktorDeliveryError::new(
        error.top.outcome,
        error.top.cause,
        error.top.refusal,
        error.top.failure_id,
    );

    let error = error
        .er::<LatestCallErr>(operation.name)
        .er_at(operation.caller);

    Err((delivery, error.er_report()))
}

impl<I, O> Stream for AktorRemoteLatestResults<I, O> {
    type Item = Result<O, (AktorDeliveryError, String)>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        if let Some(task) = &mut this.driver
            && let Poll::Ready(result) = Pin::new(task).poll(cx)
        {
            this.driver = None;

            if let Err(error) = result {
                this.shared.fail(er_new!(
                    (
                        AktorDeliveryOutcome::NeverRan,
                        AktorRemoteCause::Closed,
                        "latest driver stopped"
                    ),
                    error
                ));
            }
        }

        let replacement = cx.waker().clone();
        let mut slot = this.shared.slot.lock();
        if let Some(output) = slot.output.take().or_else(|| slot.terminal.take().map(Err)) {
            drop(slot);
            return Poll::Ready(Some(delivery_result(this.operation, output)));
        }
        if slot.finished {
            return Poll::Ready(None);
        }

        let previous = slot.wake.replace(replacement);
        drop(slot);
        drop(previous);
        Poll::Pending
    }
}
impl<I, O> Drop for AktorRemoteLatestResults<I, O> {
    fn drop(&mut self) {
        let discarded = {
            let mut slot = self.shared.slot.lock();
            slot.discard_output = true;
            (slot.output.take(), slot.terminal.take(), slot.wake.take())
        };
        drop(discarded);
    }
}

impl<I, O> Slot<I, O> {
    fn store(&mut self, output: ErResult<O, LatestErr>) -> Option<ErResult<O, LatestErr>> {
        if self.discard_output {
            Some(output)
        } else {
            self.output.replace(output)
        }
    }
}

impl Update {
    fn next(previous: u64, timeout: Duration) -> ErResult<Self, LatestErr> {
        let revision = previous.checked_add(1).er((
            AktorDeliveryOutcome::NeverRan,
            AktorRemoteCause::Closed,
            "latest revisions exhausted",
        ))?;
        let deadline = Instant::now().checked_add(timeout).er((
            AktorDeliveryOutcome::NeverRan,
            AktorRemoteCause::Setup,
            "latest timeout overflow",
        ))?;

        Ok(Self {
            revision,
            encoded: None,
            deadline,
            outcome: AktorDeliveryOutcome::NeverRan,
            previous_attempt_may_have_run: false,
        })
    }
}

impl<I, O> Input<I> for Shared<I, O> {
    fn send(&self, input: I) {
        let (pending, output, wake) = {
            let mut slot = self.slot.lock();
            if slot.finished {
                return;
            }

            match Update::next(slot.revision, self.timeout) {
                Ok(update) => {
                    slot.revision = update.revision;
                    let pending = Pending {
                        input: Some(input),
                        update,
                    };
                    (slot.pending.replace(pending), slot.output.take(), None)
                }
                Err(error) => {
                    slot.finished = true;
                    (
                        slot.pending.take(),
                        slot.store(Err(error)),
                        slot.wake.take(),
                    )
                }
            }
        };

        self.changed.notify_one();
        if let Some(wake) = wake {
            wake.wake();
        }
        drop((pending, output));
    }

    fn configure(&self, max_attempts: NonZeroUsize) {
        self.slot.lock().max_attempts = max_attempts;
    }

    fn clone_sender(&self) {
        self.slot.lock().senders += 1;
    }

    fn close_sender(&self) {
        self.slot.lock().senders -= 1;
        self.changed.notify_one();
    }
}

impl<I, O> Shared<I, O> {
    pub fn new(timeout: Duration) -> Self {
        Self {
            timeout,
            slot: Mutex::new(Slot {
                revision: 0,
                pending: None,
                output: None,
                terminal: None,
                senders: 1,
                discard_output: false,
                finished: false,
                wake: None,
                max_attempts: NonZeroUsize::MIN,
            }),
            changed: Notify::new(),
            progress: watch::channel(Progress::default()).0,
        }
    }

    pub fn encode(&self, revision: u64, encode: fn(&I) -> CodecResult<Vec<u8>>) -> Option<Update> {
        let input = {
            let mut slot = self.slot.lock();
            let pending = slot.pending.as_mut()?;
            if pending.update.revision != revision {
                return None;
            }

            match pending.input.take() {
                Some(input) => input,
                None => return Some(pending.update.clone()),
            }
        };

        let encoded = encode(&input).map(Arc::new).er(type_name::<I>()).er_share();

        let mut slot = self.slot.lock();
        let pending = slot.pending.as_mut()?;
        if pending.update.revision != revision {
            return None;
        }

        pending.update.encoded = Some(encoded);
        Some(pending.update.clone())
    }

    pub fn deadline(&self) -> ErResult<Instant, driver::SessionErr> {
        Instant::now()
            .checked_add(self.timeout)
            .er((AktorRemoteCause::Setup, "latest timeout overflow"))
    }

    pub fn max_attempts(&self) -> usize {
        self.slot.lock().max_attempts.get()
    }

    pub fn mark_retry(&self) {
        if let Some(pending) = &mut self.slot.lock().pending {
            let update = &mut pending.update;
            update.previous_attempt_may_have_run |=
                update.outcome == AktorDeliveryOutcome::MayHaveRun;
        }
    }

    pub fn session_error(&self, error: ErTree<driver::SessionErr>) -> ErTree<LatestErr> {
        let cause = error.top.cause;
        let mut slot = self.slot.lock();
        let pending = slot.pending.as_mut().map(|pending| &mut pending.update);

        if let Some(rejected) = error.top.rejected {
            if let Some(update) = pending {
                update.outcome = rejected.outcome;
            }
            return er_new!(
                LatestErr::new(
                    rejected.outcome,
                    cause,
                    "server closed the latest session",
                    rejected.refusal,
                    rejected.failure_id
                ),
                error
            );
        }

        match pending {
            Some(update) => er_new!((update.outcome, cause, "latest session"), error),
            None => er_new!(
                (
                    AktorDeliveryOutcome::NeverRan,
                    cause,
                    "lost the latest connection"
                ),
                error
            ),
        }
    }

    pub fn pending_revision(&self) -> Option<u64> {
        Some(self.slot.lock().pending.as_ref()?.update.revision)
    }

    pub fn closing(&self) -> bool {
        let slot = self.slot.lock();
        slot.finished || (slot.senders == 0 && slot.pending.is_none())
    }

    pub fn discard_reply(&self, revision: u64) -> bool {
        let mut slot = self.slot.lock();
        if slot.revision != revision || slot.pending.is_none() {
            return true;
        }
        if !slot.discard_output {
            return false;
        }

        let pending = slot.pending.take();
        drop(slot);
        self.changed.notify_one();
        drop(pending);
        true
    }

    pub fn publish(&self, revision: u64, mut output: ErResult<O, LatestErr>) {
        let mut slot = self.slot.lock();

        if slot.revision != revision {
            return;
        }
        let Some(pending) = slot.pending.take() else {
            return;
        };

        if pending.update.previous_attempt_may_have_run
            && let Err(error) = &mut output
        {
            error.top.outcome = AktorDeliveryOutcome::MayHaveRun;
        }

        slot.finished |= output.is_err();
        let discarded = slot.store(output);
        let wake = slot.wake.take();
        drop(slot);
        drop((pending, discarded));
        self.changed.notify_one();
        if let Some(wake) = wake {
            wake.wake();
        }
    }

    pub fn finish(&self) {
        let mut slot = self.slot.lock();
        if slot.pending.is_some() {
            drop(slot);
            self.fail(er_new!((
                AktorDeliveryOutcome::NeverRan,
                AktorRemoteCause::Closed,
                "actor closed before answering the update"
            )));
            return;
        }

        slot.finished = true;
        let wake = slot.wake.take();
        drop(slot);

        if let Some(wake) = wake {
            wake.wake();
        }
    }

    pub fn fail(&self, mut error: ErTree<LatestErr>) {
        let mut slot = self.slot.lock();
        if slot.finished {
            return;
        }

        slot.finished = true;
        let pending = slot.pending.take();
        if slot.discard_output {
            drop(slot);
            return;
        }

        if let Some(pending) = &pending
            && (pending.update.previous_attempt_may_have_run
                || pending.update.outcome == AktorDeliveryOutcome::MayHaveRun)
        {
            error.top.outcome = AktorDeliveryOutcome::MayHaveRun;
        }

        let discarded = slot.terminal.replace(error);
        let wake = slot.wake.take();
        drop(slot);

        drop((pending, discarded));
        if let Some(wake) = wake {
            wake.wake();
        }
    }
}

impl<S, I: Send + 'static, O: Send + 'static, Lease, Role, C>
    TypedSession<S, I, O, Lease, Role, RemoteCodec<C>> for &AktorClient<S, Role>
where
    C: Codec<I> + Codec<O>,
{
    type Sender<F, Fut> = AktorRemoteLatestSender<I>;
    type Results = AktorRemoteLatestResults<I, O>;

    #[inline(always)]
    fn session<F, Fut>(
        self,
        operation: AktorOperation,
        _: F,
    ) -> (Self::Sender<F, Fut>, Self::Results)
    where
        F: Body<S, I, O> + Clone,
    {
        start::<I, O, C>(self.inner.clone(), operation)
    }
}

impl<S, I: Send + 'static, O: Send + 'static, Role, C> WorkerSession<S, I, O, Role, RemoteCodec<C>>
    for &AktorClient<S, Role>
where
    C: Codec<I> + Codec<O>,
{
    type Sender = AktorRemoteLatestSender<I>;
    type Results = AktorRemoteLatestResults<I, O>;

    fn open_session(self, operation: AktorOperation) -> (Self::Sender, Self::Results) {
        start::<I, O, C>(self.inner.clone(), operation)
    }
}

pub fn start<I: Send + 'static, O: Send + 'static, C: Codec<I> + Codec<O>>(
    inner: Arc<Inner>,
    operation: AktorOperation,
) -> (AktorRemoteLatestSender<I>, AktorRemoteLatestResults<I, O>) {
    let shared = Arc::new(Shared::new(inner.options.timeout));
    let sender = AktorRemoteLatestSender {
        input: shared.clone(),
    };
    let driver = match Handle::try_current() {
        Ok(runtime) => Some(runtime.spawn(driver::drive(
            inner,
            shared.clone(),
            operation,
            LatestCodec {
                encode: C::encode,
                decode: C::decode,
            },
        ))),
        Err(error) => {
            shared.fail(er_new!(
                (
                    AktorDeliveryOutcome::NeverRan,
                    AktorRemoteCause::Setup,
                    "remote latest needs a Tokio runtime"
                ),
                error
            ));
            None
        }
    };
    let results = AktorRemoteLatestResults {
        operation,
        shared,
        driver,
    };
    (sender, results)
}

impl<I> RetryRequest for AktorRemoteLatestSender<I> {
    type Options = NonZeroUsize;

    fn attempts(self, options: Self::Options) -> Self {
        self.input.configure(options);
        self
    }
}
