use super::*;

#[derive(Clone, PartialEq, Eq, Er, aktor_macros::AktorData)]
#[non_exhaustive]
pub struct WorkerError<T = ()> {
    pub cause: WorkerCause,
    #[er(fmt_skip)]
    pub data: Option<T>,
}

#[derive(Clone, PartialEq, Eq, Er, aktor_macros::AktorData)]
pub enum WorkerCause {
    Closed,
    Full,
    Codec,
    Setup,
    Cleanup,
    Crashed,
    Protocol,
    UnknownOperation(String),
    /// The browser couldn't prepare a transfer buffer or post the message.
    Transport,
    Version {
        expected: u32,
        actual: u32,
    },
    Build {
        expected: String,
        actual: String,
    },
    Capacity {
        required: usize,
        available: usize,
    },
    ByteBudget {
        required: usize,
        available: usize,
    },
    InvalidSetup(crate::AktorSetupError),
}

impl<T> WorkerError<T> {
    /// Describe a failed worker operation with its cause.
    pub fn new(cause: WorkerCause) -> Self {
        Self { cause, data: None }
    }
}
