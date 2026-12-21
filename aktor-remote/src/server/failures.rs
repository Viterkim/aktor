use crate::{Cause, lock::Mutex};
use aktor::listener::panic_report;
use er::*;
use std::{
    panic::{AssertUnwindSafe, catch_unwind},
    sync::Arc,
};
use tokio::sync::Notify;

#[derive(Er)]
pub struct ServerError;

#[derive(Clone, PartialEq, Eq, Er)]
pub enum ServerFailure {
    Session { cause: Cause },
    Listener { cause: Cause },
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
    client: Arc<dyn Fn(ErSharedTree<ServerFailure>) + Send + Sync>,
    panicked: Arc<Notify>,
}
impl Failures {
    pub fn new(client: impl Fn(ErSharedTree<ServerFailure>) + Send + Sync + 'static) -> Self {
        Self {
            app: Arc::default(),
            client: Arc::new(client),
            panicked: Arc::default(),
        }
    }

    pub fn record(&self, error: ErTree<ServerFailure>) {
        match &error.top {
            ServerFailure::Session { .. } => {
                let error = error.er_share();
                let reported = catch_unwind(AssertUnwindSafe(|| (self.client)(error.clone())));

                if let Err(payload) = reported {
                    let panic = er_new!(ClosurePanic, panic_report(payload));
                    let failure = er_new!(ServerFailure::OnClientError, [error, panic]);

                    self.app.lock().push(failure);
                    self.panicked.notify_one();
                }
            }
            ServerFailure::OutOfResources => {
                let mut app = self.app.lock();
                if app.iter().all(|known| known.top != error.top) {
                    app.push(error);
                }
            }
            ServerFailure::Listener { .. }
            | ServerFailure::ActorClosed
            | ServerFailure::OnClientError
            | ServerFailure::DropOnClientError => self.app.lock().push(error),
        }
    }

    pub async fn closure_panicked(&self) {
        self.panicked.notified().await;
    }

    pub fn finish(self) -> Vec<ErTree<ServerFailure>> {
        let mut errors = std::mem::take(&mut *self.app.lock());

        if let Err(payload) = catch_unwind(AssertUnwindSafe(|| drop(self.client))) {
            errors.push(er_new!(
                ServerFailure::DropOnClientError,
                panic_report(payload)
            ));
        }

        errors
    }
}
