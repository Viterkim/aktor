use super::*;

#[derive(Clone, PartialEq, Eq, Er, pakke::Pak)]
pub enum WorkerCause {
    Closed,
    Full,
    Codec,
    Setup,
    Cleanup,
    Crashed,
    UnknownOperation(String),
    Transport,
    Version {
        expected: u32,
        actual: u32,
    },
    Build {
        different: String,
    },
    InvalidSetup(crate::AktorSetupError),
    WrongType {
        operation: String,
        expected: String,
    },
    UnexpectedMessage {
        message: String,
        expected: String,
        operation: Option<String>,
    },
    WrongCall {
        message: String,
        id: u64,
        running: Option<u64>,
        operation: Option<String>,
    },
    LostCall {
        id: u64,
    },
    NoInput {
        operation: String,
    },
}
