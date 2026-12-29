mod impls;

pub use impls::{can_retry, can_reuse_connection};

use aktor::{FailureId, Pak, message::AktorDeliveryOutcome};
use er::*;

/// `outcome` is `MayHaveRun` if ANY attempt might have run. The other fields describe the last attempt.
#[derive(Clone, PartialEq, Eq, Er)]
pub struct AktorDeliveryError {
    pub outcome: AktorDeliveryOutcome,
    pub cause: AktorRemoteCause,
    pub refusal: Option<AktorRefusal>,
    /// For an actor crash, the same id as in the server's `on_client_error`.
    pub failure_id: Option<FailureId>,
}

#[derive(Pak, Clone, Copy, Debug, PartialEq, Eq)]
pub enum AktorRemoteCause {
    Connection,
    Timeout,
    Protocol,
    Codec,
    /// The function ran and the reply exceeded the smaller of the two `max_frame` limits.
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
