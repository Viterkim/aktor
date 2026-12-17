use super::*;
use crate::AktorFailureInput;
use crate::{group::shutdown::catch_panics, message::consumed, queue, serve::Mail};
use core::ops::{Deref, DerefMut};
use er::*;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};

impl<S, Role> AktorTask<S, Role> {
    pub(crate) fn closed_handle(#[cfg(aktor_dedicated)] name: &str, kill: AktorKillSwitch) -> Self
    where
        S: 'static,
    {
        let (inner, mailbox) = queue::closed_channel();

        #[cfg(aktor_dedicated)]
        inner.admission.manage(kill.clone(), name);
        inner.admission.shutdown();
        drop(mailbox);

        Self {
            inner,
            kill,
            role: PhantomData,
        }
    }

    fn new_handle(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            kill: self.kill.clone(),
            role: PhantomData,
        }
    }

    pub(crate) fn bind_role<NewRole>(self) -> AktorTask<S, NewRole> {
        AktorTask {
            inner: self.inner,
            kill: self.kill,
            role: PhantomData,
        }
    }

    #[track_caller]
    pub fn spawn<O, Form: 'static>(
        &self,
        work: impl Future<Output = O> + Send + 'static,
        policy: crate::AktorJob,
    ) -> crate::AktorOwnerTask<O::Value, O::Error>
    where
        O: crate::AktorJobOutput<Form> + 'static,
        O::Error: Send + 'static,
        O::Value: Send + 'static,
    {
        self.inner
            .spawn(work, policy, crate::queue::JobFrom::Member)
    }
}
impl<S, Role> Clone for AktorTask<S, Role> {
    fn clone(&self) -> Self {
        self.new_handle()
    }
}

impl<S> Deref for AktorTaskState<S> {
    type Target = S;

    fn deref(&self) -> &S {
        self.value.as_deref().unwrap_or_else(|| consumed())
    }
}
impl<S> DerefMut for AktorTaskState<S> {
    fn deref_mut(&mut self) -> &mut S {
        self.value.as_deref_mut().unwrap_or_else(|| consumed())
    }
}

impl<S> Drop for AktorTaskState<S> {
    fn drop(&mut self) {
        let Some(value) = self.value.take() else {
            return;
        };
        let previous = core::mem::replace(&mut *lock(&self.owner.slot), Slot::Returned(value));

        if let Slot::Away(Some(waiting)) = previous {
            waiting.wake();
        }
    }
}

impl<S> Drop for ReturnSlot<S> {
    fn drop(&mut self) {
        let slot = core::mem::replace(&mut *lock(&self.slot), Slot::Away(None));

        catch_panics(
            || drop(slot),
            |payload| {
                let owner = &self.job_owner;
                let admission = owner.admission.upgrade();
                let failure = er_new!(
                    owner.source(crate::AktorPhase::Drop),
                    crate::panic::panic_tree(payload)
                );
                owner.kill.record_loss(
                    AktorFailureInput::from_tree(failure),
                    false,
                    admission.as_ref().map(|mailbox| &mailbox.lost),
                    |_| {},
                );
            },
        );
    }
}

impl<S> Slot<S> {
    fn recover(owner: &Owner<S>, cx: &Context<'_>) -> Poll<AktorTaskState<S>> {
        let wake = cx.waker().clone();
        let mut slot = lock(&owner.slot);

        match &mut *slot {
            Self::Away(waiting) => {
                let previous = waiting.replace(wake);
                drop(slot);
                drop(previous);
                Poll::Pending
            }
            Self::Returned(_) => {
                let Self::Returned(value) = core::mem::replace(&mut *slot, Self::Away(None)) else {
                    consumed()
                };
                Poll::Ready(AktorTaskState {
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

pub fn message(operation: AktorOperation, job: impl Job + Send + 'static) -> Message {
    let named = Box::pin(Named { operation, job });
    Message(named)
}

impl Mail for Message {
    type State = State;

    fn operation(&self) -> AktorOperation {
        self.0.operation
    }

    async fn run<'a>(&'a mut self, state: &'a mut State, hooks: &'a mut CallHooks<dyn Any>) {
        let mut first = true;
        poll_fn(|cx| {
            let named = self.0.as_mut().project();
            named
                .job
                .poll(cx, &mut **state, &mut first, hooks, *named.operation)
        })
        .await;
    }
}

impl<J: Job> Run for J {
    fn poll(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        state: &mut dyn Any,
        first: &mut bool,
        hooks: &mut CallHooks<dyn Any>,
        operation: AktorOperation,
    ) -> Poll<()> {
        let state = state
            .downcast_mut::<Leased<J::State>>()
            .unwrap_or_else(|| consumed());

        let lease = ready!(state.take(cx, first));
        let returned = ready!(self.poll_job(cx, lease, &state.owner, hooks, operation));

        // A manually built request can return another actor's state.
        if Arc::ptr_eq(&returned.owner, &state.owner) {
            state.lease = Some(returned);
        }

        Poll::Ready(())
    }
}

impl<S> Leased<S> {
    #[inline(never)]
    fn take(&mut self, cx: &Context<'_>, first: &mut bool) -> Poll<Option<AktorTaskState<S>>> {
        // Once the job starts, it can hold the lease across any number of polls.
        if !*first {
            return Poll::Ready(None);
        }

        let lease = match self.lease.take() {
            Some(lease) => lease,
            None => ready!(Slot::recover(&self.owner, cx)),
        };

        *first = false;
        Poll::Ready(Some(lease))
    }
}

impl<I, Fut> CallState<I, Fut> {
    pub fn start<S: 'static>(
        mut self: Pin<&mut Self>,
        mut state: AktorTaskState<S>,
        factory: fn(AktorTaskState<S>, I) -> Fut,
        hooks: &mut CallHooks<dyn Any>,
        operation: AktorOperation,
    ) {
        // If the before hook panics, dropping the input while we're unwinding could cause a second panic.
        hooks.before(&mut *state, operation);
        let CallStateOwn::Queued { input } = self.as_mut().project_replace(Self::Done) else {
            consumed()
        };
        self.set(Self::Running {
            future: factory(state, input),
        });
    }

    pub fn poll<S: 'static, O>(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        owner: &Owner<S>,
        hooks: &mut CallHooks<dyn Any>,
        operation: AktorOperation,
    ) -> Poll<(AktorTaskState<S>, O)>
    where
        Fut: Future<Output = (AktorTaskState<S>, O)>,
    {
        let CallStateProj::Running { future } = self.as_mut().project() else {
            consumed()
        };
        let (mut state, output) = ready!(future.poll(cx));

        let output = finish(
            output,
            &mut || self.set(Self::Done),
            &mut state,
            owner,
            hooks,
            operation,
        );
        Poll::Ready((state, output))
    }
}

#[inline(never)]
fn finish<S: 'static, O>(
    output: O,
    clear: &mut dyn FnMut(),
    state: &mut AktorTaskState<S>,
    owner: &Owner<S>,
    hooks: &mut CallHooks<dyn Any>,
    operation: AktorOperation,
) -> O {
    let (output, ()) = crate::panic::keep_during(output, || {
        clear();
        if Arc::ptr_eq(&state.owner, owner) {
            hooks.after(&mut **state, operation);
        }
    });
    output
}

#[inline(never)]
fn reply<O>(sender: Option<oneshot::Sender<O>>, output: O) {
    if let Some(sender) = sender {
        let _ = sender.send(output);
    }
}

impl<S, I, O, Fut> Job for Call<S, I, O, Fut>
where
    S: Send + 'static,
    I: Send + 'static,
    O: Send + 'static,
    Fut: Future<Output = (AktorTaskState<S>, O)> + Send + 'static,
{
    type State = S;

    fn poll_job(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        state: Option<AktorTaskState<S>>,
        owner: &Owner<S>,
        hooks: &mut CallHooks<dyn Any>,
        operation: AktorOperation,
    ) -> Poll<AktorTaskState<S>> {
        let mut this = self.project();

        if let Some(state) = state {
            this.state
                .as_mut()
                .start(state, *this.factory, hooks, operation);
        }

        let (state, output) = core::task::ready!(this.state.poll(cx, owner, hooks, operation));

        reply(this.reply.take(), output);

        Poll::Ready(state)
    }
}

impl<S: Send + 'static> Job for IntervalJob<S> {
    type State = S;

    fn poll_job(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        state: Option<AktorTaskState<S>>,
        owner: &Owner<S>,
        hooks: &mut CallHooks<dyn Any>,
        operation: AktorOperation,
    ) -> Poll<AktorTaskState<S>> {
        let this = self.get_mut();

        if let Some(mut state) = state {
            hooks.before(&mut *state, operation);

            let mut run = lock(&this.run).take().unwrap_or_else(|| consumed());
            let future = catch_unwind(AssertUnwindSafe(|| run.run(state)));
            let previous = lock(&this.run).replace(run);
            drop(previous);

            this.future = Some(match future {
                Ok(future) => future,
                Err(payload) => resume_unwind(payload),
            });
        }

        if let Some(future) = &mut this.future {
            ready!(future.as_mut().poll(cx));
            this.future = None;
        }

        let mut state = ready!(Slot::recover(owner, cx));
        hooks.after(&mut *state, operation);

        Poll::Ready(state)
    }
}

#[cfg(any(
    all(
        any(feature = "tokio", feature = "std_thread"),
        not(target_family = "wasm")
    ),
    all(
        feature = "wasm_browser_workers",
        target_family = "wasm",
        target_os = "unknown"
    )
))]
impl<S, R> crate::start_context::Application for AktorTask<S, R> {
    fn application(&self, _: crate::start_context::GroupCreation) -> crate::AktorKillSwitch {
        self.kill.clone()
    }
}

impl TaskOwner {
    fn source(&self, phase: crate::AktorPhase) -> crate::AktorFailureSource<()> {
        crate::AktorFailureSource::actor((), self.name.clone(), self.kind, phase)
    }

    pub async fn run(mut self) {
        use futures_util::FutureExt;

        if let Some(future) = self.future.as_mut()
            && let Err(payload) = AssertUnwindSafe(future).catch_unwind().await
        {
            self.kill.fail(AktorFailureInput::from_tree(er_new!(
                self.source(crate::AktorPhase::Join),
                crate::panic::panic_tree(&payload)
            )));
            crate::group::shutdown::drop_panic(
                payload,
                &self.kill,
                self.source(crate::AktorPhase::Drop),
            );
        }
    }
}
impl Drop for TaskOwner {
    fn drop(&mut self) {
        let future = self.future.take();
        crate::group::shutdown::contain_with(
            || drop(future),
            &self.kill,
            || self.source(crate::AktorPhase::Drop),
        );
    }
}
