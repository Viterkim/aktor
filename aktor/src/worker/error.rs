use super::*;

#[derive(Clone, PartialEq, Eq, Er, pakke::Pak)]
#[non_exhaustive]
pub struct WorkerError<T = ()> {
    pub cause: WorkerCause,
    #[er(fmt_skip)]
    pub data: Option<T>,
}

#[derive(Clone, PartialEq, Eq, Er, pakke::Pak)]
pub enum WorkerCause {
    Closed,
    Full,
    Codec,
    Setup,
    Cleanup,
    Crashed,
    Protocol,
    UnknownOperation(String),
    Transport,
    Version { expected: u32, actual: u32 },
    Build { different: String },
    InvalidSetup(crate::AktorSetupError),
}

impl<T> WorkerError<T> {
    pub fn new(cause: WorkerCause) -> Self {
        Self { cause, data: None }
    }
}
