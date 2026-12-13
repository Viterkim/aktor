use super::*;
use futures_core::Stream;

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
impl<I> InstallSender<I> for LatestSender<I> {
    type Stored = Self;

    fn install(self) -> Self {
        self
    }
}

impl<I, O> LatestResults<I, O> {
    pub async fn next(&mut self) -> Option<Result<O, (crate::AktorDeliveryError, String)>> {
        poll_fn(|cx| Pin::new(&mut *self).poll_next(cx)).await
    }

    #[cfg(test)]
    pub async fn seen(&self, revision: u64) {
        self.shared
            .seen
            .subscribe()
            .wait_for(|seen| *seen >= revision)
            .await
            .unwrap();
    }

    #[cfg(test)]
    pub fn buffered(&self) -> bool {
        self.shared.lock().output.is_some()
    }
}
fn public<O>(output: ErResult<O, LatestErr>) -> Result<O, (crate::AktorDeliveryError, String)> {
    output
        .er_with(|err| {
            crate::AktorDeliveryError::new(
                err.outcome,
                aktor::message::RemoteDeliveryCause::Remote {
                    cause: err.cause,
                    rejection: err.rejection,
                },
            )
        })
        .er_split()
}

impl<I, O> futures_core::Stream for LatestResults<I, O> {
    type Item = Result<O, (crate::AktorDeliveryError, String)>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.as_mut().get_mut();
        this.receipt
            .poll(cx, |cx| {
                poll_output(&this.shared, &mut this.driver, cx).map(Option::transpose)
            })
            .map(Result::transpose)
    }
}

#[derive(Er)]
struct PollDriverErr {
    task: tokio::task::Id,
}

fn poll_output<I, O>(
    shared: &Shared<I, O>,
    driver: &mut Option<tokio::task::JoinHandle<()>>,
    cx: &mut Context<'_>,
) -> Poll<Option<Result<O, (crate::AktorDeliveryError, String)>>> {
    let replacement = cx.waker().clone();
    if let Some(task) = driver.as_mut()
        && let Poll::Ready(result) = Pin::new(task).poll(cx)
    {
        *driver = None;

        if let Err(error) = result.er_with(|error| PollDriverErr::new(error.id())) {
            shared.fail(er_new!(
                (
                    AktorDeliveryOutcome::NotAdmitted,
                    Cause::Closed,
                    "latest driver stopped"
                ),
                error
            ));
        }
    }

    let mut slot = shared.lock();

    if let Some(output) = slot.output.take().or_else(|| slot.terminal.take().map(Err)) {
        drop(slot);
        return Poll::Ready(Some(public(output)));
    }
    if slot.finished {
        return Poll::Ready(None);
    }

    let previous = slot.wake.replace(replacement);
    drop(slot);
    drop(previous);
    Poll::Pending
}
impl<I, O> Drop for LatestResults<I, O> {
    fn drop(&mut self) {
        let discarded = {
            let mut slot = self.shared.lock();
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

#[derive(Er)]
struct SubmitUpdateErr {
    revision: u64,
    options: AktorRetryOptions,
}

impl<I: Send, O: Send> Input<I> for Inputs<I, O> {
    fn send(&self, input: I) {
        let (pending, output, wake) = {
            let mut slot = self.shared.lock();
            if slot.finished {
                return;
            }

            let Some(revision) = slot.revision.checked_add(1) else {
                return;
            };
            slot.revision = revision;
            let options = slot.options;
            match options
                .deadline(Instant::now())
                .er::<SubmitUpdateErr>((revision, options))
            {
                Ok(deadline) => {
                    let update = Pending {
                        attempts: Vec::new(),
                        input: Some(input),
                        update: Update {
                            revision,
                            input: None,
                            deadline,
                            outcome: AktorDeliveryOutcome::NotAdmitted,
                            uncertain: false,
                            attempts: 0,
                            options,
                        },
                    };
                    (slot.pending.replace(update), slot.output.take(), None)
                }
                Err(error) => {
                    let error = er_new!(
                        (
                            AktorDeliveryOutcome::NotAdmitted,
                            Cause::Protocol,
                            "check retry options"
                        ),
                        error
                    );

                    slot.finished = true;
                    (
                        slot.pending.take(),
                        slot.store(Err(error)),
                        slot.wake.take(),
                    )
                }
            }
        };
        self.shared.changed.notify_one();
        if let Some(wake) = wake {
            wake.wake();
        }
        drop((pending, output));
    }

    fn configure(&self, options: AktorRetryOptions) {
        self.shared.lock().options = options;
    }

    fn clone_sender(&self) {
        self.shared.lock().senders += 1;
    }

    fn close_sender(&self) {
        self.shared.lock().senders -= 1;
        self.shared.changed.notify_one();
    }
}

impl<I, O> Shared<I, O> {
    pub(super) fn new(receipt: &crate::receipt::Receipt, timeout: std::time::Duration) -> Self {
        Self {
            receipt: Arc::downgrade(&receipt.pending),
            slot: Mutex::new(Slot {
                revision: 0,
                pending: None,
                output: None,
                terminal: None,
                senders: 1,
                discard_output: false,
                finished: false,
                wake: None,
                options: AktorRetryOptions {
                    attempts: core::num::NonZeroUsize::MIN,
                    timeout,
                },
            }),
            changed: Notify::new(),
            seen: watch::channel(0).0,
        }
    }

    pub fn encode(&self, revision: u64, encode: fn(&I) -> CodecResult<Vec<u8>>) -> Option<Update> {
        let input = {
            let mut slot = self.lock();
            let pending = slot.pending.as_mut()?;
            if pending.update.revision != revision {
                return None;
            }

            match pending.input.take() {
                Some(input) => input,
                None => return Some(pending.update.clone()),
            }
        };
        let encoded = encode(&input)
            .map(Arc::new)
            .map_err(aktor::data::DataError::into_parts)
            .er(())
            .er_share();

        let mut slot = self.lock();
        let pending = slot.pending.as_mut()?;
        if pending.update.revision != revision {
            return None;
        }

        pending.update.input = Some(encoded);
        Some(pending.update.clone())
    }

    pub fn attempt(&self, revision: u64) {
        if let Some(pending) = &mut self.lock().pending
            && pending.update.revision == revision
        {
            pending.update.attempts = pending.update.attempts.max(1);
        }
    }

    pub fn retry(&self, revision: u64, error: ErTree<driver::SessionErr>) {
        let mut slot = self.lock();
        let Some(pending) = slot
            .pending
            .as_mut()
            .filter(|pending| pending.update.revision == revision)
        else {
            return;
        };

        pending.attempts.push(error);
        let update = &mut pending.update;
        update.uncertain |= update.outcome == AktorDeliveryOutcome::OutcomeUnknown;
        #[derive(Er)]
        struct RetryUpdateErr {
            revision: u64,
            attempts: usize,
        }
        match update
            .options
            .deadline(Instant::now())
            .er::<RetryUpdateErr>((revision, update.attempts))
        {
            Ok(deadline) => {
                update.attempts += 1;
                update.deadline = deadline;
            }
            Err(error) => {
                drop(slot);

                let error = er_new!(
                    (
                        AktorDeliveryOutcome::NotAdmitted,
                        Cause::Protocol,
                        "check retry options"
                    ),
                    error
                );

                self.publish(revision, Err(error));
            }
        }
    }

    pub fn lock(&self) -> MutexGuard<'_, Slot<I, O>> {
        self.slot.lock()
    }

    pub fn pending(&self) -> Option<Update> {
        self.lock()
            .pending
            .as_ref()
            .map(|pending| pending.update.clone())
    }

    pub fn closing(&self) -> bool {
        let slot = self.lock();
        slot.finished || (slot.senders == 0 && slot.pending.is_none())
    }

    pub fn discard_reply(&self, revision: u64) -> bool {
        let mut slot = self.lock();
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

    pub fn publish(&self, revision: u64, output: ErResult<O, LatestErr>) {
        let mut slot = self.lock();

        if slot.revision != revision && output.is_ok() {
            return;
        }
        let Some(mut pending) = slot.pending.take() else {
            return;
        };

        let output = match output {
            Err(mut error) => {
                if pending.update.uncertain {
                    error.top.outcome = AktorDeliveryOutcome::OutcomeUnknown;
                }
                Err(error.er_add(std::mem::take(&mut pending.attempts)))
            }
            Ok(output) => Ok(output),
        };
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
        let mut slot = self.lock();
        if let Some(pending) = &slot.pending {
            let outcome = pending.update.outcome;
            drop(slot);
            self.fail(er_new!((
                outcome,
                Cause::Closed,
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

    pub fn fail(&self, error: ErTree<LatestErr>) {
        let mut slot = self.lock();
        if slot.finished {
            return;
        }

        slot.finished = true;
        let mut pending = slot.pending.take();
        if slot.discard_output {
            drop(slot);
            return;
        }

        let mut error = error;
        if let Some(pending) = &mut pending {
            if pending.update.uncertain
                || pending.update.outcome == AktorDeliveryOutcome::OutcomeUnknown
            {
                error.top.outcome = AktorDeliveryOutcome::OutcomeUnknown;
            }
            error = error.er_add(std::mem::take(&mut pending.attempts));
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
    TypedSession<S, I, O, Lease, Role, aktor::dispatch::RemoteCodec<C>> for &Client<S, Role>
where
    C: Codec<I> + Codec<O>,
{
    type Sender<Fut> = LatestSender<I>;
    type Results = LatestResults<I, O>;

    fn session<F, Fut>(
        self,
        operation: AktorOperation,
        _: F,
        _: fn(Lease, I) -> Fut,
    ) -> (Self::Sender<Fut>, Self::Results)
    where
        F: for<'s> AsyncFnOnce(&'s mut S, I) -> O + Clone + Send + 'static,
        Fut: Future<Output = (Lease, O)>,
    {
        start::<I, O, C>(self.inner.clone(), operation)
    }
}

#[derive(Er)]
struct StartLatestErr {
    operation: &'static str,
}

pub fn start<I: Send + 'static, O: Send + 'static, C: Codec<I> + Codec<O>>(
    inner: Arc<Inner>,
    operation: AktorOperation,
) -> (LatestSender<I>, LatestResults<I, O>) {
    let receipt = crate::receipt::Receipt::default();
    let shared = Arc::new(Shared::new(&receipt, inner.options.timeout));
    let input = Arc::new(Inputs {
        shared: shared.clone(),
    });
    let driver = match tokio::runtime::Handle::try_current().er::<StartLatestErr>(operation.name) {
        Ok(runtime) => Some(runtime.spawn(driver::drive(
            inner,
            shared.clone(),
            operation,
            C::encode,
            C::decode,
        ))),
        Err(error) => {
            shared.fail(er_new!(
                (
                    AktorDeliveryOutcome::NotAdmitted,
                    Cause::Closed,
                    "remote latest needs a Tokio runtime"
                ),
                error
            ));
            None
        }
    };
    (
        LatestSender { input },
        LatestResults {
            shared,
            driver,
            receipt,
        },
    )
}

impl<I> aktor::call::RetryRequest for LatestSender<I> {
    type Options = AktorRetryOptions;

    fn retry(self, options: Self::Options) -> Self {
        self.input.configure(options);
        self
    }
}
