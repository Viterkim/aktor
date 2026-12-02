use crate::{AktorDeliveryOutcome, Cause};
use aktor::FailureId;
use er::*;
use parking_lot::Mutex;
use std::sync::Arc;

/// Error returned when a [`Server`](crate::Server) fails to listen or closes with failures.
#[derive(Clone, Er)]
pub enum ServerError {
    Listen {
        cause: Cause,
    },
    Shutdown {
        #[er(fmt_skip)]
        failures: Vec<ServerFailure>,
    },
}

/// One failure recorded by a [`Server`](crate::Server) before shutdown finished.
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
    ShutdownTimeout,
}

#[derive(Clone, Default)]
pub(super) struct Failures(Arc<Mutex<Vec<ErTree<ServerFailure>>>>);

impl Failures {
    pub fn record(&self, error: ErTree<ServerFailure>) {
        self.0.lock().push(error);
    }

    pub fn finish(&self) -> Result<(), (ServerError, String)> {
        let errors = std::mem::take(&mut *self.0.lock());
        let failures: Vec<_> = errors.iter().map(|error| error.top.clone()).collect();
        er_all!(ServerError::shutdown(failures), errors).er_split()
    }
}
