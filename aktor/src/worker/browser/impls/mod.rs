pub mod inner;

mod reply;
mod request;

use super::*;
use crate::dispatch::{OwnedState, ReadState, Transport, WriteState};

pub fn opened<W: AktorWorkerContract>(
    worker: &AktorWorker<W>,
) -> Result<W::Ready, crate::setup::StartFailure<W::StartError>> {
    use crate::{AktorStartReason, setup::LaunchError};

    if worker.inner.closed.get() {
        let mut error = LaunchError::new(AktorStartReason::Stopping);
        error.failure_id = worker
            .inner
            .failure
            .borrow()
            .as_ref()
            .and_then(|failure| failure.failure_id);
        return Err(er_new!(error));
    }

    worker
        .opened
        .take()
        .er(|| LaunchError::new(AktorStartReason::WorkerHandshake))
}

impl<W: AktorWorkerContract> AktorWorker<W> {
    pub(crate) async fn observe_ready(
        &self,
    ) -> Result<(), crate::setup::StartFailure<W::StartError>> {
        match observe(self.inner.ready.subscribe()).await {
            Ok(()) => Ok(()),
            Err(failure) => Err(failure.startup()),
        }
    }

    pub(crate) fn home(&self) -> (crate::ActorId, Option<String>) {
        let name = String::from(&*self.inner.name);
        (self.inner.group.actor_id(), Some(name))
    }

    pub(crate) fn control(&self) -> WorkerControl {
        WorkerControl {
            inner: self.inner.clone(),
        }
    }

    #[cfg(feature = "testing")]
    pub fn executing(&self) -> bool {
        self.inner.executing.get()
    }

    #[cfg(feature = "testing")]
    pub fn outstanding(&self) -> (usize, usize) {
        (
            self.inner.outstanding.borrow().len(),
            self.inner.options.max_outstanding_bytes - self.inner.bytes.available_permits(),
        )
    }
}
impl<W: AktorWorkerContract> Clone for AktorWorker<W> {
    fn clone(&self) -> Self {
        Self {
            state: PhantomData,
            opened: self.opened.clone(),
            inner: self.inner.clone(),
        }
    }
}

impl<S, I, O: 'static, Role, W: AktorWorkerContract<State = S, Role = Role>, C>
    Transport<S, I, O, Role, C> for &AktorWorker<W>
where
    C: Codec<I> + Codec<O>,
{
    type Request = AktorWorkerRequest<S, I, O, Role>;

    fn request(self, operation: AktorOperation, input: I) -> Self::Request {
        AktorWorkerRequest {
            sender: Some(self.inner.clone()),
            runner: self
                .inner
                .runner
                .then(|| (self.inner.group.clone(), self.inner.name.clone())),
            dead: crate::turn::DeadCall::new(operation),
            state: PhantomData,
            operation,
            input: Some(input),
            encoded: None,
            encoder: <C as Codec<I>>::encode,
            decoder: decode_output::<C, O>,
            admission: None,
            reply: None,
            stopped: false,
        }
    }
}

#[derive(Clone)]
pub(crate) struct WorkerControl {
    inner: Rc<Inner>,
}
impl WorkerControl {
    pub(crate) fn shutdown(&self) {
        self.inner.shutdown();
    }

    pub fn abandon(&self) {
        self.inner.abandon();
    }

    pub(crate) fn give_up(&self, stuck: crate::AktorStuck) -> bool {
        if stuck == crate::AktorStuck::Kill {
            let lost_call = self.inner.active.get().is_some();
            self.inner
                .close_with_error(WireFailure::new(WorkerCause::Closed), lost_call);
            self.inner.continue_shutdown(true);
        }

        *self.inner.retirement.borrow() == Some(OwnerExit::Terminated)
    }

    pub(crate) async fn retirement(&self) -> OwnerExit {
        struct Waiting<'a>(Option<&'a Inner>);
        impl Drop for Waiting<'_> {
            fn drop(&mut self) {
                if let Some(inner) = self.0
                    && let End::Waiting(Some(message)) = &*inner.end.borrow()
                {
                    inner.record_release(Some(&WireFailure::cleanup(message)));
                }
            }
        }

        let mut waiting = Waiting(Some(&self.inner));
        let mut retirement = self.inner.retirement.subscribe();
        let result = retirement.wait_for(Option::is_some).await;
        waiting.0 = None;

        match result {
            Ok(status) => status.unwrap_or(OwnerExit::StillRunning),
            Err(_) => {
                self.inner.group.retirement_publisher_lost();
                OwnerExit::StillRunning
            }
        }
    }

    pub(crate) fn init(&self) -> crate::InitState {
        match self.inner.ready.borrow().as_ref() {
            Some(Ok(())) => crate::InitState::Ready,
            Some(Err(failure)) => failure.evidence,
            _ => crate::InitState::Unknown,
        }
    }
}

#[cfg(feature = "wasm_browser_worker_server")]
pub fn fatal(error: WireFailure) -> ! {
    wasm_bindgen::throw_str(&error.report)
}

impl<S: 'static, W: AktorWorkerContract<State = S>> ReadState<S, W::Role> for &AktorWorker<W, S> {
    type Lease = OwnedState<W::State>;
}
impl<S: 'static, W: AktorWorkerContract<State = S>> WriteState<S, W::Role> for &AktorWorker<W, S> {
    type Lease = OwnedState<W::State>;
}

impl<C: AktorWorkerContract> crate::start_context::Application for AktorWorker<C> {
    fn application(&self, _: crate::start_context::GroupCreation) -> crate::AktorKillSwitch {
        self.inner.group.clone()
    }
}
