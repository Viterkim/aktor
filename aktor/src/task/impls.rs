use super::*;
use crate::{
    AktorFailureInput,
    group::shutdown::catch_panics,
    message::{completion::Answer, consumed},
    report::RuntimeDroppedActor,
    serve::Mail,
};
use core::ops::{Deref, DerefMut};
use er::*;

impl<S, Role> AktorOnTask<S, Role> {
    pub(crate) fn home(&self) -> (crate::ActorId, Option<String>) {
        #[cfg(aktor_threads)]
        return self.inner.admission.home();
        #[cfg(not(aktor_threads))]
        (self.kill.actor_id(), None)
    }

    pub(crate) fn bind_role<NewRole>(self) -> AktorOnTask<S, NewRole> {
        AktorOnTask {
            inner: self.inner,
            kill: self.kill,
            role: PhantomData,
        }
    }

    #[track_caller]
    pub fn spawn<O, Form: 'static>(
        &self,
        work: impl Future<Output = O> + Send + 'static,
        policy: crate::AktorAtStop,
    ) -> crate::AktorJobReceipt<O::Value, O::Err>
    where
        O: crate::AktorJobOutput<Form> + 'static,
        O::Err: Send + 'static,
        O::Value: Send + 'static,
    {
        self.inner
            .spawn(work, policy, crate::queue::JobFrom::Member)
    }
}
impl<S, Role> Clone for AktorOnTask<S, Role> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            kill: self.kill.clone(),
            role: PhantomData,
        }
    }
}

impl<S> Deref for AktorOnTaskState<S> {
    type Target = S;

    fn deref(&self) -> &S {
        self.value.as_deref().unwrap_or_else(|| consumed())
    }
}
impl<S> DerefMut for AktorOnTaskState<S> {
    fn deref_mut(&mut self) -> &mut S {
        self.value.as_deref_mut().unwrap_or_else(|| consumed())
    }
}

impl<S> Drop for AktorOnTaskState<S> {
    fn drop(&mut self) {
        let Some(value) = self.value.take() else {
            return;
        };
        let previous = core::mem::replace(&mut *lock(&self.owner.slot), Slot::Returned(value));

        if let Slot::Away(waiting) = previous {
            waiting.wake(|payload| self.owner.job_owner.caught(payload));
        }
    }
}

impl<S> Drop for ReturnSlot<S> {
    fn drop(&mut self) {
        let slot = core::mem::replace(&mut *lock(&self.slot), Slot::Away(Theirs::default()));

        catch_panics(|| drop(slot), |payload| self.job_owner.drop_failed(payload));
    }
}

impl DropFailed for JobOwner {
    fn caught(&self, payload: Payload) {
        self.caught(payload);
    }

    #[cold]
    fn drop_failed(&self, payload: &Box<dyn Any + Send>) {
        let admission = self.admission.upgrade();
        let failure = er_new!(
            self.source(crate::AktorPhase::Drop),
            crate::panic::panics_in(payload)
        );
        self.kill.record_loss(
            AktorFailureInput::from_tree(failure),
            false,
            admission.as_ref().map(|mailbox| &mailbox.lost),
            |_| {},
        );
    }
}

impl<S> Slot<S> {
    fn recover(owner: &Owner<S>, cx: &Context<'_>) -> Poll<AktorOnTaskState<S>> {
        let wake = Theirs::of(cx);
        let mut slot = lock(&owner.slot);

        match &mut *slot {
            Self::Away(waiting) => {
                let previous = waiting.replace(wake);
                drop(slot);
                drop(previous);
                Poll::Pending
            }
            Self::Returned(_) => {
                let Self::Returned(value) =
                    core::mem::replace(&mut *slot, Self::Away(Theirs::default()))
                else {
                    consumed()
                };
                Poll::Ready(AktorOnTaskState {
                    value: Some(value),
                    owner: owner.clone(),
                })
            }
        }
    }
}

impl<S> Leased<S> {
    pub async fn into_inner(self) -> S {
        let mut lease = match self.lease {
            Some(lease) => lease,
            None => poll_fn(|cx| Slot::recover(&self.owner, cx)).await,
        };

        *lease.value.take().unwrap_or_else(|| consumed())
    }
}

impl Message {
    pub fn new(operation: AktorOperation, job: Arc<dyn Job>) -> Self {
        Self {
            operation,
            job,
            finished: false,
        }
    }
}
impl Mail for Message {
    type State = State;

    fn operation(&self) -> AktorOperation {
        self.operation
    }

    fn any(state: &mut State) -> &mut dyn Any {
        &mut **state
    }

    async fn run<'a>(&'a mut self, state: &'a mut State, hooks: &'a mut CallHooks<dyn Any>) {
        poll_fn(|cx| self.job.poll(cx, &mut **state, hooks, self.operation)).await;
        self.finished = true;
    }

    fn discard(mut self) {
        self.finished = true;
        self.job.close();
    }

    fn leaves(queued: &crate::queue::mailbox::Queued<Self>) {
        queued.withdraw();
    }

    #[cfg(aktor_browser_threads)]
    fn twin(&self) -> Self {
        Self {
            operation: self.operation,
            job: self.job.clone(),
            finished: true,
        }
    }
}
impl Drop for Message {
    fn drop(&mut self) {
        if self.finished {
            return;
        }

        // If the input's drop panics while we're already unwinding, the process aborts.
        if !std::thread::panicking() {
            self.job.close();
        } else if let Err(secondary) = crate::panic::catch(|| self.job.close()) {
            crate::owner_tasks::unwinding(secondary, Some(self.operation.caller));
        }
    }
}

impl<S> Leased<S> {
    pub fn poll_take(&mut self, cx: &Context<'_>) -> Poll<AktorOnTaskState<S>> {
        match self.lease.take() {
            Some(lease) => Poll::Ready(lease),
            None => Slot::recover(&self.owner, cx),
        }
    }

    pub fn poll_turn(
        &mut self,
        cx: &Context<'_>,
        run: fn(&mut S) -> crate::AktorNext,
    ) -> Poll<crate::AktorNext> {
        let lease = ready!(self.poll_take(cx));
        Poll::Ready(run(self.lease.insert(lease)))
    }

    // A manually built request can return another actor's state.
    fn is_ours(&self, lease: &AktorOnTaskState<S>) -> bool {
        Arc::ptr_eq(&lease.owner, &self.owner)
    }

    fn give_back(&mut self, lease: AktorOnTaskState<S>) {
        if self.is_ours(&lease) {
            self.lease = Some(lease);
        }
    }
}

pub fn leased<S: 'static>(state: &mut dyn Any) -> &mut Leased<S> {
    state.downcast_mut().unwrap_or_else(|| consumed())
}

impl<S: 'static, O> Running<S, O> {
    pub fn poll<I>(
        &mut self,
        cx: &mut Context<'_>,
        leased: &mut Leased<S>,
        begin: Begin<S, I, O>,
        input: impl FnOnce() -> Option<I>,
        hooks: &mut CallHooks<dyn Any>,
        operation: AktorOperation,
    ) -> Poll<Option<O>> {
        let future = match &mut self.0 {
            Some(future) => future,
            None => {
                let mut lease = ready!(leased.poll_take(cx));
                let Some(input) = input() else {
                    leased.give_back(lease);
                    return Poll::Ready(None);
                };

                let input = match hooks.around() {
                    Some(hooks) => {
                        crate::panic::keep_during(input, || hooks.before(&mut *lease, operation)).0
                    }
                    None => input,
                };
                self.0.insert(begin(lease, input))
            }
        };
        let (mut lease, output) = ready!(future.as_mut().poll(cx));

        let (output, ()) = crate::panic::keep_during(output, || {
            self.0 = None;
            if leased.is_ours(&lease) {
                hooks.after(&mut *lease, operation);
            }
        });
        leased.give_back(lease);

        Poll::Ready(Some(output))
    }
}

impl<S, I, O> Packet<S, I, O> {
    pub fn new(begin: Begin<S, I, O>, input: I, waiting: Theirs) -> Self {
        Self {
            begin,
            call: Mutex::new(Call {
                input: Some(input),
                running: Running(None),
            }),
            completion: Completion::new(waiting),
        }
    }
}
impl<S: Send, I: Send, O: Send> Answer<O, ()> for Packet<S, I, O> {
    fn completion(&self) -> &Completion<O, ()> {
        &self.completion
    }
}
impl<S: Send + 'static, I: Send, O: Send> Job for Packet<S, I, O> {
    fn poll(
        &self,
        cx: &mut Context<'_>,
        state: &mut dyn Any,
        hooks: &mut CallHooks<dyn Any>,
        operation: AktorOperation,
    ) -> Poll<()> {
        let mut call = lock(&self.call);
        let Call { input, running } = &mut *call;
        let output = ready!(running.poll(
            cx,
            leased(state),
            self.begin,
            || input.take(),
            hooks,
            operation,
        ));

        drop(call);
        if let Some(output) = output {
            self.completion.finish(Ok(output));
        }

        Poll::Ready(())
    }

    fn close(&self) {
        let call = {
            let mut call = lock(&self.call);
            Call {
                input: call.input.take(),
                running: Running(call.running.0.take()),
            }
        };

        self.completion.finish(Err(()));
        drop(call);
    }
}

impl<S: Send + 'static> Job for IntervalJob<S> {
    fn poll(
        &self,
        cx: &mut Context<'_>,
        state: &mut dyn Any,
        hooks: &mut CallHooks<dyn Any>,
        operation: AktorOperation,
    ) -> Poll<()> {
        let leased = leased::<S>(state);
        let mut tick = lock(&self.tick);

        if let Tick::Due = *tick {
            let mut lease = ready!(leased.poll_take(cx));
            hooks.before(&mut *lease, operation);

            let mut run = lock(&self.run).take().unwrap_or_else(|| consumed());
            let future = crate::panic::catch(|| run.run(lease));
            let previous = lock(&self.run).replace(run);
            drop(previous);

            *tick = match future {
                Ok(future) => Tick::Running(future),
                Err(payload) => crate::panic::resume(payload),
            };
        }

        if let Tick::Running(future) = &mut *tick {
            ready!(future.as_mut().poll(cx));
            *tick = Tick::Returning;
        }

        let mut lease = ready!(Slot::recover(&leased.owner, cx));
        hooks.after(&mut *lease, operation);
        leased.lease = Some(lease);

        Poll::Ready(())
    }

    fn close(&self) {
        let tick = core::mem::replace(&mut *lock(&self.tick), Tick::Returning);
        drop(tick);
    }
}

#[cfg(any(aktor_threads, aktor_browser_workers))]
impl<S, R> crate::start_context::Application for AktorOnTask<S, R> {
    fn application(&self, _: crate::start_context::GroupCreation) -> crate::AktorKillSwitch {
        self.kill.clone()
    }
}

impl TaskOwner {
    pub async fn run(mut self) {
        let ran = poll_fn(|cx| {
            let Some(running) = &mut self.running else {
                consumed();
            };

            let polled = crate::panic::catch(|| {
                running
                    .polls
                    .poll(&self.owner.kill, cx, |cx| running.serving.as_mut().poll(cx))
            });
            match polled {
                Ok(Poll::Pending) => Poll::Pending,
                Ok(Poll::Ready(())) => {
                    let running = self.running.take();
                    Poll::Ready(crate::panic::catch(|| drop(running)))
                }
                Err(payload) => Poll::Ready(Err(payload)),
            }
        })
        .await;

        if let Err(payload) = ran {
            self.owner.kill.fail(AktorFailureInput::from_tree(er_new!(
                self.owner.source(crate::AktorPhase::Join),
                crate::panic::panics_in(&payload)
            )));
            crate::group::shutdown::drop_panic(
                payload,
                &self.owner.kill,
                self.owner.source(crate::AktorPhase::Drop),
            );
        }
    }
}
impl Drop for TaskOwner {
    fn drop(&mut self) {
        let running = self.running.take();
        // `Report` leaves it to whoever caught the panic, but this one came from outside and took our runtime with it.
        let lost = running.is_some() && std::thread::panicking();

        crate::group::shutdown::contain_with(
            || drop(running),
            &self.owner.kill,
            || self.owner.source(crate::AktorPhase::Drop),
        );

        if lost {
            self.owner.kill.fail(AktorFailureInput::from_tree(er_new!(
                self.owner.source(crate::AktorPhase::Join),
                RuntimeDroppedActor
            )));
        }
    }
}

shows! {
    [S, Role] AktorOnTask<S, Role> (actor => name: actor.inner.admission.name());
    [S] AktorOnTaskState<S>;
    [] Message (message => call: message.operation.name);
}
