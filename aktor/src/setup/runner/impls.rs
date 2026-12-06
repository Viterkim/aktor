use super::*;
use crate::setup::impls::poll_launch;

impl<P> Future for AktorRunnerResult<P> {
    type Output = Result<P, AktorRunnerEnded>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.future).poll(cx)
    }
}

impl<S: Member<Group = AktorGroup, Handles: RunnerMember>> Future for AktorRunnerStarting<S> {
    type Output = Running<S::Handles, S::Opened, S::Error>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let (handles, opened) = core::task::ready!(poll_launch(&mut this.start, cx))?;
        let (calls, product) = handles.member(Token);

        Poll::Ready(Ok((
            AktorRunner {
                product: Mutex::new(Some(Box::new(move || product.take(Token)))),
                owner: AktorRunnerOwner {
                    calls,
                    lifetime: Lifetime {
                        kill: this.kill.clone(),
                    },
                },
            },
            opened,
        )))
    }
}

#[cfg(not(target_family = "wasm"))]
impl<S, Role> AktorRunnerHandle<crate::Aktor<S, Role>> {
    /// Run a job beside this actor's calls. Once the runner is closing, the job is dropped and
    /// its receipt resolves to `AktorJobError::Unfinished`.
    #[track_caller]
    pub fn spawn<O, E>(
        &self,
        work: impl Future<Output = O> + Send + 'static,
        policy: crate::AktorJob,
    ) -> crate::AktorOwnerTask<O::Value, E>
    where
        O: crate::AktorJobOutput<E> + 'static,
        E: Send + 'static,
        O::Value: Send + 'static,
    {
        self.handle
            .handle
            .inner
            .spawn(work, policy, crate::queue::JobFrom::Runner)
    }
}

#[cfg(all(feature = "tokio", not(target_family = "wasm")))]
impl<S, Role> AktorRunnerHandle<crate::AktorTask<S, Role>> {
    /// Run a job beside this actor's calls. Once the runner is closing, the job is dropped and
    /// its receipt resolves to `AktorJobError::Unfinished`.
    #[track_caller]
    pub fn spawn<O, E>(
        &self,
        work: impl Future<Output = O> + Send + 'static,
        policy: crate::AktorJob,
    ) -> crate::AktorOwnerTask<O::Value, E>
    where
        O: crate::AktorJobOutput<E> + 'static,
        E: Send + 'static,
        O::Value: Send + 'static,
    {
        self.handle
            .inner
            .spawn(work, policy, crate::queue::JobFrom::Runner)
    }
}

#[cfg(aktor_browser_local)]
impl<S: 'static, Role>
    AktorRunnerHandle<crate::local::Handle<S, Role, crate::local::clock::Browser>>
{
    /// Run a job beside this actor's calls. Once the runner is closing, the job is dropped and
    /// its receipt resolves to `AktorJobError::Unfinished`.
    #[track_caller]
    pub fn spawn<O, E>(
        &self,
        work: impl Future<Output = O> + 'static,
        policy: crate::AktorJob,
    ) -> crate::local::LocalJob<O::Value, E>
    where
        O: crate::AktorJobOutput<E> + 'static,
        E: 'static,
        O::Value: 'static,
    {
        self.handle.admit_job(
            work,
            policy,
            core::panic::Location::caller(),
            crate::local::JobFrom::Runner,
        )
    }
}
