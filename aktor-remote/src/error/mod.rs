mod impls;

pub use impls::{keeps_connection, tries_again};

use aktor::{FailureId, Pak, message::AktorDeliveryOutcome};
use er::*;

/// `cause`, `refusal` and `failure_id` are about the last try. `outcome` counts the ones before it too.
#[derive(Clone, PartialEq, Eq, Er)]
pub struct AktorDeliveryError {
    pub outcome: AktorDeliveryOutcome,
    pub cause: AktorRemoteCause,
    /// Why the server didn't let it in.
    pub refusal: Option<AktorRefusal>,
    /// The crash that took the call with it, `on_client_error` on the server gets the same id.
    pub failure_id: Option<FailureId>,
}

#[derive(Pak, Clone, Copy, Debug, PartialEq, Eq)]
pub enum AktorRemoteCause {
    Connection,
    Timeout,
    Protocol,
    Codec,
    /// The function ran, but its answer is over the smaller `max_frame` of the two sides.
    ReplyTooLarge {
        size: u64,
        limit: u32,
    },
    Closed,
    Crashed,
    Setup,
}

#[derive(Pak, Clone, Copy, PartialEq, Eq, Er)]
pub enum AktorRefusal {
    ExpectedHello,
    InvalidFrameLimit { limit: u32 },
    ProtocolMismatch { received: u32, expected: u32 },
    UnsupportedOperation,
    UnadvertisedOperation,
    UnknownOperation,
    SessionIdentity,
    SessionGeneration { received: u64, previous: u64 },
    ConnectionLimit,
    ServerClosed,
    ActorClosed,
}

#[derive(Pak)]
pub struct WireFailure {
    pub failure_id: Option<FailureId>,
    pub outcome: AktorDeliveryOutcome,
    pub cause: AktorRemoteCause,
    pub refusal: Option<AktorRefusal>,
    pub owner_report: Option<String>,
}

#[derive(Er)]
pub enum ReceivedErr {
    Refused(AktorRefusal),
    Failed(AktorRemoteCause),
}
