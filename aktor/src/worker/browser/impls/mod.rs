mod admission;
mod inner;
mod reply;
mod request;

use super::*;
use crate::{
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
        let ready = wait_ready(self.inner.ready.subscribe());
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

    /// Number of queued and running calls. Excludes calls waiting for capacity.
    #[cfg(feature = "testing")]
    pub fn outstanding(&self) -> usize {
        self.inner.queue.borrow().calls.len() + usize::from(self.inner.active.get().is_some())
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
                dead: DeadCall::new(operation),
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

    pub fn cut(&self) -> bool {
        self.inner.cut()
    }

    pub(crate) async fn retirement(&self) -> OwnerExit {
        let mut retirement = self.inner.retirement.subscribe();
        match retirement.wait_for(Option::is_some).await {
            Ok(status)
                if *status == Some(OwnerExit::Terminated)
                    && self.past_grace()
                    && !self.inner.shutdown_sent.get() =>
            {
                OwnerExit::EndNotStarted
            }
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

    pub(crate) fn init(&self) -> InitState {
        match self.inner.ready.borrow().as_ref() {
            Some(Ok(())) => InitState::Ready,
            Some(Err(failure)) => failure.evidence,
            None => InitState::Unknown,
        }
    }
}

impl<S: AktorWebWorkerContract, R> ReadState<S, R, OnHandle> for &AktorWebWorker<S, R> {
    type Lease = OwnedState<S>;
}
impl<S: AktorWebWorkerContract, R> WriteState<S, R, OnHandle> for &AktorWebWorker<S, R> {
    type Lease = OwnedState<S>;
}

impl<S: AktorWebWorkerContract, R> crate::start_context::Application for AktorWebWorker<S, R> {
    fn application(&self, _: crate::start_context::GroupCreation) -> AktorKillSwitch {
        self.inner.group.clone()
    }
}

shows! {
    [S: AktorWebWorkerContract, R] AktorWebWorker<S, R> (worker => name: worker.inner.name);
}
