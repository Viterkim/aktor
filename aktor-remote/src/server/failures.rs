use crate::{AktorAddress, AktorPeer, AktorRefusal, AktorRemoteCause, WireFailure, lock::Mutex};
use aktor::{
    listener::{catch, panic_report},
    message::{AktorDeliveryOutcome, ForwardError},
};
use er::*;
use std::{error::Error, sync::Arc};
use tokio::sync::Notify;

#[derive(Er)]
pub struct ServerError {
    pub address: AktorAddress,
}

#[derive(Clone, PartialEq, Eq, Er)]
pub enum AktorClientFailure {
    Session {
        client: AktorPeer,
        cause: AktorRemoteCause,
    },
    /// Accept failed without a peer address, e.g. on disconnect or resource exhaustion.
    NotAccepted,
    /// Same `failure_id` as in the client's `AktorDeliveryError`.
    ActorCrashed {
        client: AktorPeer,
        failure_id: aktor::FailureId,
    },
}

#[derive(PartialEq, Eq, Er)]
pub enum ServerFailure {
    Listener { cause: AktorRemoteCause },
    ActorClosed,
    OutOfResources,
    OnClientError,
    DropOnClientError,
}

#[derive(Er)]
struct ClosurePanic;

#[derive(Clone)]
pub struct Failures {
    app: Arc<Mutex<Vec<ErTree<ServerFailure>>>>,
    client: Arc<dyn Fn(ErSharedTree<AktorClientFailure>) + Send + Sync>,
    pub callback_panicked: Arc<Notify>,
}
impl Failures {
    pub fn new(client: impl Fn(ErSharedTree<AktorClientFailure>) + Send + Sync + 'static) -> Self {
        Self {
            app: Arc::default(),
            client: Arc::new(client),
            callback_panicked: Arc::default(),
        }
    }

    pub fn record_client(&self, error: ErTree<AktorClientFailure>) {
        let error = error.er_share();
        let reported = catch(|| (self.client)(error.clone()));

        if let Err(payload) = reported {
            let panic = er_new!(ClosurePanic, panic_report(payload));

            self.record(er_new!(ServerFailure::OnClientError, [error, panic]));
            self.callback_panicked.notify_one();
        }
    }

    pub fn record(&self, error: ErTree<ServerFailure>) {
        let mut app = self.app.lock();
        if error.top == ServerFailure::OutOfResources
            && app.iter().any(|known| known.top == error.top)
        {
            return;
        }

        app.push(error);
    }

    pub fn finish(self) -> Vec<ErTree<ServerFailure>> {
        let mut errors = std::mem::take(&mut *self.app.lock());

        if let Err(payload) = catch(|| drop(self.client)) {
            errors.push(er_new!(
                ServerFailure::DropOnClientError,
                panic_report(payload)
            ));
        }

        errors
    }
}

#[derive(Clone)]
pub struct ClientFailures {
    pub all: Failures,
    pub client: AktorPeer,
}
impl ClientFailures {
    #[track_caller]
    pub fn session<E: Error + Send + Sync + 'static>(
        &self,
        cause: AktorRemoteCause,
        error: ErTree<E>,
    ) {
        let failure = AktorClientFailure::session(self.client.clone(), cause);
        self.all.record_client(er_new!(failure, error));
    }
}
impl WireFailure {
    pub fn closed(((outcome, report), failure_id): ForwardError, errors: &ClientFailures) -> Self {
        let owner_report = report.clone();
        let cause = match failure_id {
            Some(failure_id) => {
                errors.all.record_client(er_new!(
                    AktorClientFailure::actor_crashed(errors.client.clone(), failure_id),
                    (outcome, report)
                ));
                AktorRemoteCause::Crashed
            }
            None => AktorRemoteCause::Closed,
        };
        let refusal = match outcome {
            AktorDeliveryOutcome::NeverRan => Some(AktorRefusal::ActorClosed),
            AktorDeliveryOutcome::MayHaveRun => None,
        };

        Self {
            failure_id,
            outcome,
            cause,
            refusal,
            owner_report: Some(owner_report),
        }
    }
}
