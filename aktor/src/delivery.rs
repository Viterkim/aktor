#[cfg(any(
    aktor_dedicated,
    feature = "bevy",
    feature = "local",
    all(feature = "remote", unix, not(target_family = "wasm"))
))]
use er::*;

#[cfg(any(aktor_dedicated, feature = "bevy"))]
#[cfg_attr(feature = "transport", derive(aktor_macros::AktorData))]
#[derive(Clone, Copy, Er, PartialEq, Eq)]
pub enum RemoteOutcome {
    #[cfg(all(feature = "remote", unix, not(target_family = "wasm")))]
    /// The call did not enter the queue.
    NotAdmitted,
    /// The call was dropped before its operation ran.
    Discarded,
    /// The operation may have run, but its answer was lost.
    OutcomeUnknown,
}

#[cfg(all(feature = "remote", unix, not(target_family = "wasm")))]
/// The retry policy uses the cause to decide whether to reconnect.
#[cfg_attr(feature = "transport", derive(aktor_macros::AktorData))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RemoteCause {
    Connection,
    Timeout,
    Protocol,
    Codec,
    Closed,
}

#[cfg(all(feature = "remote", unix, not(target_family = "wasm")))]
#[derive(aktor_macros::AktorData, Clone, Copy, PartialEq, Eq, Er)]
pub enum RemoteRejection {
    ExpectedHello,
    InvalidFrameLimit { limit: u32 },
    ProtocolMismatch { received: u32, expected: u32 },
    BuildMismatch,
    UnsupportedOperation,
    SessionIdentity,
    SessionGeneration { received: u64, previous: u64 },
    ConnectionLimit,
    UnknownOperation,
    AdmissionRefused,
    ActorClosed,
    Dispatch,
    ReplyTooLarge { size: u64, limit: u32 },
    ReplyEncoding,
}

#[cfg(all(feature = "remote", unix, not(target_family = "wasm")))]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RemoteDeliveryCause {
    Local,
    Remote {
        cause: RemoteCause,
        rejection: Option<RemoteRejection>,
    },
}

#[cfg(all(feature = "remote", unix, not(target_family = "wasm")))]
#[derive(Clone, Er, PartialEq, Eq)]
pub struct RemoteDeliveryError {
    pub outcome: RemoteOutcome,
    pub cause: RemoteDeliveryCause,
}

#[cfg(any(
    feature = "local",
    all(feature = "remote", unix, not(target_family = "wasm"))
))]
/// The call could not be delivered or its reply was lost.
#[derive(Clone, Copy, Er, PartialEq, Eq)]
pub struct AktorDeliveryError;
