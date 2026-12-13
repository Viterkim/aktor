use crate::{AktorDeliveryOutcome, Cause};
use aktor::FailureId;
use er::*;
use parking_lot::Mutex;
use std::{
    panic::{AssertUnwindSafe, catch_unwind},
    sync::Arc,
};
use tokio::sync::Notify;

#[derive(Er)]
pub struct ServerError;

#[derive(Clone, PartialEq, Eq, Er)]
pub enum ServerFailure {
    Cast {
        operation: String,
        outcome: AktorDeliveryOutcome,
        cause: Cause,
        failure_id: Option<FailureId>,
    },
    Session {
        cause: Cause,
    },
    Listener {
        cause: Cause,
    },
    ActorClosed,
    OutOfResources,
    OnClientError,
}

#[derive(Er)]
struct ClosurePanic(ErPanic);

#[derive(Clone)]
pub struct Failures {
    app: Arc<Mutex<Vec<ErTree<ServerFailure>>>>,
    client: Arc<dyn Fn(ErTree<ServerFailure>) + Send + Sync>,
    panicked: Arc<Notify>,
}
impl Failures {
    pub fn new(client: impl Fn(ErTree<ServerFailure>) + Send + Sync + 'static) -> Self {
        Self {
            app: Arc::default(),
            client: Arc::new(client),
            panicked: Arc::default(),
        }
    }

    pub fn record(&self, error: ErTree<ServerFailure>) {
        match &error.top {
            ServerFailure::Cast { .. } | ServerFailure::Session { .. } => {
                let reported = catch_unwind(AssertUnwindSafe(|| (self.client)(error)));

                if let Err(payload) = reported {
                    let panic = er_new!(ClosurePanic(payload.into()));

                    self.record_once(er_new!(ServerFailure::OnClientError, panic));
                    self.panicked.notify_one();
                }
            }
            ServerFailure::OutOfResources | ServerFailure::OnClientError => self.record_once(error),
            ServerFailure::Listener { .. } | ServerFailure::ActorClosed => {
                self.app.lock().push(error)
            }
        }
    }

    // These can keep happening for as long as the app runs.
    fn record_once(&self, error: ErTree<ServerFailure>) {
        let mut app = self.app.lock();

        if app.iter().all(|known| known.top != error.top) {
            app.push(error);
        }
    }

    pub async fn closure_panicked(&self) {
        self.panicked.notified().await;
    }

    pub fn finish(&self) -> Vec<ErTree<ServerFailure>> {
        std::mem::take(&mut *self.app.lock())
    }
}
