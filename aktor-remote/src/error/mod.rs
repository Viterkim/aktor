use crate::AktorDeliveryOutcome;
use aktor::AktorData;
pub use aktor::message::{RemoteCause as Cause, RemoteRejection as Rejection};
use er::*;

mod impls;

#[derive(Clone, AktorData)]
pub struct WireFailure {
    pub failure_id: Option<aktor::FailureId>,
    pub outcome: AktorDeliveryOutcome,
    pub cause: Cause,
    pub reason: Rejection,
    pub owner_report: Option<String>,
}
