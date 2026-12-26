mod admission;
mod inner;
mod reply;
mod request;

use super::*;
use crate::{
    AktorStartReason,
    dispatch::{OnHandle, OwnedState, ReadState, Transport, WriteState},
    setup::{StartAnswer, group::awaited},
};

pub fn opened<S: AktorWebWorkerContract>(
    worker: &AktorWebWorker<S>,
) -> StartAnswer<<S::Start as Start>::Ready> {
    if worker.inner.closed.get() {
        er_bail!(|_| AktorStartReason::Stopping);
    }

    worker.opened.take().er(AktorStartReason::WorkerHandshake)
}

impl<S: AktorWebWorkerContract> AktorWebWorker<S> {
    pub fn bind_role<R>(self) -> AktorWebWorker<S, R> {
        AktorWebWorker {
            role: PhantomData,
            opened: self.opened,
            inner: self.inner,
        }
    }
}
impl<S: AktorWebWorkerContract, R> AktorWebWorker<S, R> {
    pub(crate) async fn observe_ready(&self) -> StartAnswer {
        let ready = observe(self.inner.ready.subscribe());
        match awaited(self.inner.group.clone(), ready).await {
            Ok(()) => Ok(()),
            Err(failure) => {
                self.inner.forget_start_error();
                Err(failure.startup::<<S::Start as Start>::Error>(&self.inner))
            }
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

    /// The calls in line and the one that's running, without the ones that wait for a place.
    #[cfg(feature = "testing")]
    pub fn outstanding(&self) -> usize {
        self.inner.queue.borrow().line.len() + usize::from(self.inner.active.get().is_some())
    }
}
impl<S: AktorWebWorkerContract, R> Clone for AktorWebWorker<S, R> {
    fn clone(&self) -> Self {
        Self {
            role: PhantomData,
            opened: self.opened.clone(),
            inner: self.inner.clone(),
        }
    }
}

impl<S: AktorWebWorkerContract, I, O: 'static, Role, C> Transport<S, I, O, Role, C>
    for &AktorWebWorker<S, Role>
where
    C: Codec<I> + Codec<O>,
{
    type Request = AktorWebWorkerRequest<S, I, O, Role>;

    fn request(self, operation: AktorOperation, input: I) -> Self::Request {
        AktorWebWorkerRequest {
            state: PhantomData,
            operation,
            pending: Some((self.inner.clone(), input)),
            encoder: <C as Codec<I>>::encode_same_program,
            decoder: decode_output::<C, O>,
            reply: AktorWebWorkerReply {
                response: None,
                inner: Rc::downgrade(&self.inner),
                runner: self
                    .inner
                    .runner
                    .then(|| (self.inner.group.clone(), self.inner.name.clone())),
                status: ReplyStatus::Waiting,
                dead: crate::turn::DeadCall::new(operation),
            },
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

    pub(crate) fn give_up(&self) -> bool {
        self.inner.cut();
        self.inner.continue_shutdown(true);

        *self.inner.retirement.borrow() == Some(OwnerExit::Terminated)
    }

    pub(crate) async fn retirement(&self) -> OwnerExit {
        struct Waiting<'a>(Option<&'a Inner>);
        impl Drop for Waiting<'_> {
            fn drop(&mut self) {
                if let Some(inner) = self.0
                    && let End::Waiting(Some(message)) = &*inner.end.borrow()
                {
                    inner.record_release(&WireFailure::cleanup(message));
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

    pub fn past_grace(&self) -> bool {
        self.inner.past_grace.get()
    }

    pub(crate) fn init(&self) -> crate::InitState {
        match self.inner.ready.borrow().as_ref() {
            Some(Ok(())) => crate::InitState::Ready,
            Some(Err(failure)) => failure.evidence,
            _ => crate::InitState::Unknown,
        }
    }
}

#[cfg(aktor_worker_server)]
pub fn fatal(error: WireFailure) -> ! {
    wasm_bindgen::throw_str(&error.report)
}

impl<S: AktorWebWorkerContract, R> ReadState<S, R, OnHandle> for &AktorWebWorker<S, R> {
    type Lease = OwnedState<S>;
}
impl<S: AktorWebWorkerContract, R> WriteState<S, R, OnHandle> for &AktorWebWorker<S, R> {
    type Lease = OwnedState<S>;
}

impl<S: AktorWebWorkerContract, R> crate::start_context::Application for AktorWebWorker<S, R> {
    fn application(&self, _: crate::start_context::GroupCreation) -> crate::AktorKillSwitch {
        self.inner.group.clone()
    }
}

shows! {
    [S: AktorWebWorkerContract, R] AktorWebWorker<S, R> (worker => name: worker.inner.name);
}
