use super::*;
use crate::{message::consumed, queue, serve::Mail};
use core::ops::{Deref, DerefMut};
use er::*;

impl<S, Role> AktorTask<S, Role> {
    pub(crate) fn closed_handle(#[cfg(aktor_dedicated)] name: &str, kill: AktorKillSwitch) -> Self {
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

    /// Run a job beside this actor's calls. During close, the job is dropped and its receipt
    /// resolves to `AktorJobError::Dropped`.
    #[track_caller]
    pub fn spawn<O, E>(
        &self,
        work: impl Future<Output = O> + Send + 'static,
        policy: crate::AktorJob,
    ) -> crate::AktorOwnerTask<O::Value, E>
    where
        O: crate::AktorJobOutput<E> + 'static,
        E: Send + Sync + 'static,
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
        self.guard.as_ref().unwrap_or_else(|| consumed())
    }
}
impl<S> DerefMut for AktorTaskState<S> {
    fn deref_mut(&mut self) -> &mut S {
        self.guard.as_mut().unwrap_or_else(|| consumed())
    }
}

impl<S> Leased<S> {
    /// The state back for `end`, once whatever holds the lease let go of it.
    pub async fn into_inner(self) -> Option<S> {
        match self.lease {
            Some(mut lease) => lease.guard.take(),
            None => self.owner.lock().await.take(),
        }
    }
}

impl<S: Send + 'static> Mail<S> for Message<S> {
    type State = Leased<S>;

    fn operation(&self) -> Operation {
        self.operation
    }

    fn run<'a>(
        &'a mut self,
        state: &'a mut Leased<S>,
        hooks: &'a mut CallHooks<S>,
    ) -> impl Future<Output = ()> + 'a {
        let (lease, waiting) = match state.lease.take() {
            Some(lease) => (Some(lease), None),
            None => match state.owner.clone().try_lock_owned() {
                Ok(guard) => (Some(AktorTaskState { guard }), None),
                Err(_) => (
                    None,
                    Some(Box::pin(state.owner.clone().lock_owned()) as AktorTaskFuture<'static, _>),
                ),
            },
        };

        Running {
            job: self.job.as_mut(),
            state,
            lease,
            waiting,
            hooks,
            operation: self.operation,
        }
    }
}

impl<S: Send + 'static> Future for Running<'_, S> {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = self.get_mut();

        if this.lease.is_some() {
            #[cfg(feature = "tokio")]
            core::task::ready!(core::pin::pin!(tokio::task::coop::consume_budget()).poll(cx));
        } else if let Some(waiting) = &mut this.waiting {
            let guard = core::task::ready!(waiting.as_mut().poll(cx));

            this.waiting = None;
            this.lease = Some(AktorTaskState { guard });
        }

        let lease = core::task::ready!(this.job.as_mut().poll(
            cx,
            this.lease.take(),
            &this.state.owner,
            this.hooks,
            this.operation
        ));

        // A manually built request can return another actor's state.
        this.state.lease = lease
            .filter(|lease| Arc::ptr_eq(OwnedMutexGuard::mutex(&lease.guard), &this.state.owner));

        Poll::Ready(())
    }
}

impl<I, Fut> CallState<I, Fut> {
    pub fn start<S>(
        mut self: Pin<&mut Self>,
        mut state: AktorTaskState<S>,
        factory: fn(AktorTaskState<S>, I) -> Fut,
        hooks: &mut CallHooks<S>,
        operation: Operation,
    ) {
        // Keep the input in the job until a panicking before hook has unwound.
        hooks.before(&mut state, operation);
        let CallStateOwn::Queued { input } = self.as_mut().project_replace(Self::Done) else {
            consumed()
        };
        self.set(Self::Running {
            future: factory(state, input),
        });
    }

    pub fn poll<S, O>(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        owner: &Arc<Mutex<Option<S>>>,
        hooks: &mut CallHooks<S>,
        operation: Operation,
    ) -> Poll<(AktorTaskState<S>, O)>
    where
        Fut: Future<Output = (AktorTaskState<S>, O)>,
    {
        let CallStateProj::Running { future } = self.as_mut().project() else {
            consumed()
        };
        let (mut state, output) = core::task::ready!(future.poll(cx));

        let (output, ()) = crate::panic::keep_during(output, || {
            self.set(Self::Done);
            if Arc::ptr_eq(OwnedMutexGuard::mutex(&state.guard), owner) {
                hooks.after(&mut state, operation);
            }
        });

        Poll::Ready((state, output))
    }
}

impl<S, I, O, Fut> Job<S> for Call<S, I, O, Fut>
where
    S: Send + 'static,
    I: Send + 'static,
    O: Send + 'static,
    Fut: Future<Output = (AktorTaskState<S>, O)> + Send + 'static,
{
    fn poll(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        state: Option<AktorTaskState<S>>,
        owner: &Arc<Mutex<Option<S>>>,
        hooks: &mut CallHooks<S>,
        operation: Operation,
    ) -> Poll<Option<AktorTaskState<S>>> {
        let mut this = self.project();

        if let Some(state) = state {
            this.state
                .as_mut()
                .start(state, *this.factory, hooks, operation);
        }

        let (state, output) = core::task::ready!(this.state.poll(cx, owner, hooks, operation));

        if let Some(reply) = this.reply.take() {
            // The caller can drop its reply after the operation starts.
            let _ = reply.send(output);
        }

        Poll::Ready(Some(state))
    }
}

impl<S: Send + 'static> Job<S> for IntervalJob<S> {
    fn poll(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        state: Option<AktorTaskState<S>>,
        owner: &Arc<Mutex<Option<S>>>,
        hooks: &mut CallHooks<S>,
        operation: Operation,
    ) -> Poll<Option<AktorTaskState<S>>> {
        let this = self.get_mut();

        if let Some(mut state) = state {
            hooks.before(&mut state, operation);
            this.future = Some(this.run.lock().run(state));
        }

        if let Some(future) = &mut this.future {
            core::task::ready!(future.as_mut().poll(cx));

            this.future = None;
            this.relock = Some(Box::pin(owner.clone().lock_owned()));
        }

        let Some(relock) = &mut this.relock else {
            return Poll::Ready(None);
        };
        let mut state = AktorTaskState {
            guard: core::task::ready!(relock.as_mut().poll(cx)),
        };

        this.relock = None;

        if state.guard.is_some() {
            hooks.after(&mut state, operation);
        }

        Poll::Ready(Some(state))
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
        use std::panic::AssertUnwindSafe;

        if let Some(future) = self.future.as_mut()
            && let Err(payload) = AssertUnwindSafe(future).catch_unwind().await
        {
            self.kill.fail(
                er_new!(
                    self.source(crate::AktorPhase::Join),
                    crate::panic::panic_tree(&payload)
                )
                .into(),
            );
            crate::group::shutdown::contain_drop(
                payload,
                &self.kill,
                self.source(crate::AktorPhase::Drop),
            );
        }
    }
}
impl Drop for TaskOwner {
    fn drop(&mut self) {
        // A runtime can cancel the task before the first poll. Its captures still belong here.
        let future = self.future.take();
        crate::group::shutdown::contain_with(
            || drop(future),
            &self.kill,
            || self.source(crate::AktorPhase::Drop),
        );
    }
}
