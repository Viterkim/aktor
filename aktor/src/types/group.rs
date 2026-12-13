use super::AktorGroupError;
use er::*;

#[derive(Clone, Copy, Er)]
pub(crate) enum RegistrationErr {
    NotStarted,
    Stopping,
    Stopped,
}

#[cfg(any(aktor_shared_group, feature = "embassy_cross_core", test))]
impl RegistrationErr {
    pub(crate) fn public(&self) -> AktorGroupError {
        match self {
            Self::NotStarted => AktorGroupError::NotStarted,
            Self::Stopping => AktorGroupError::Stopping,
            Self::Stopped => AktorGroupError::Stopped,
        }
    }
}

#[cfg(any(aktor_shared_group, feature = "embassy_cross_core", test))]
#[derive(Er)]
pub(crate) struct RegisterOwnerErr {
    pub name: alloc::string::String,
    pub kind: crate::AktorExecution,
    pub reason: RegistrationErr,
}

#[derive(Er)]
pub(crate) enum ClaimListenerErr {
    Stopped,
    AlreadyListening,
}

impl ClaimListenerErr {
    pub(crate) fn public(&self) -> AktorGroupError {
        match self {
            Self::Stopped => AktorGroupError::Stopped,
            Self::AlreadyListening => AktorGroupError::ListenerTaken,
        }
    }
}

#[derive(Er)]
pub(crate) enum RegisterShutdownErr {
    AlreadyRegistered,
    Stopped,
    Stopping,
}

impl RegisterShutdownErr {
    pub(crate) fn public(&self) -> AktorGroupError {
        match self {
            Self::AlreadyRegistered => AktorGroupError::ShutdownTaken,
            Self::Stopped => AktorGroupError::Stopped,
            Self::Stopping => AktorGroupError::Stopping,
        }
    }
}
