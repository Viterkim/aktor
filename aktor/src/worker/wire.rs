use crate::dispatch::DataCodec;
use er::*;
use pakke::{Encode, Pak, SentBytes, same_program::Sent};

#[track_caller]
pub fn encode<T: Encode>(value: &T) -> Result<Sent, String> {
    pakke::same_program::encode(value).er_report()
}

#[track_caller]
pub fn decode<T: Pak>(bytes: &[u8]) -> Result<T, String> {
    pakke::same_program::decode(bytes).er_report()
}

pub trait Codec<T> {
    const NAME: &'static str;

    fn shape() -> String;

    fn encode(value: &T) -> Result<Vec<u8>, String>;
    fn decode(bytes: &[u8]) -> Result<T, String>;

    fn encode_same_program(value: &T) -> Result<Sent, String>;
    fn decode_same_program(bytes: &[u8]) -> Result<T, String>;
}
impl<T, C: Codec<T>> Codec<T> for crate::dispatch::RemoteCodec<C> {
    const NAME: &'static str = C::NAME;

    fn shape() -> String {
        C::shape()
    }

    fn encode(value: &T) -> Result<Vec<u8>, String> {
        C::encode(value)
    }

    fn decode(bytes: &[u8]) -> Result<T, String> {
        C::decode(bytes)
    }

    fn encode_same_program(value: &T) -> Result<Sent, String> {
        C::encode_same_program(value)
    }

    fn decode_same_program(bytes: &[u8]) -> Result<T, String> {
        C::decode_same_program(bytes)
    }
}

impl<T: Pak> Codec<T> for DataCodec {
    const NAME: &'static str = " [pakke]";

    fn shape() -> String {
        pakke::shape::<T>()
    }

    fn encode(value: &T) -> Result<Vec<u8>, String> {
        // Tokio and the compressor keep copies, so aktor-remote can't wipe secrets.
        let bytes = pakke::encode(value).er_report()?;
        Ok(bytes.into_unwiped_vec())
    }

    fn decode(bytes: &[u8]) -> Result<T, String> {
        pakke::decode(bytes).er_report()
    }

    fn encode_same_program(value: &T) -> Result<Sent, String> {
        encode(value)
    }

    fn decode_same_program(bytes: &[u8]) -> Result<T, String> {
        decode(bytes)
    }
}

// Without `do_not_recommend` rustc points inside a library error instead of at the function returning it.
#[doc(hidden)]
#[diagnostic::on_unimplemented(
    message = "`{Self}` can't be sent back to the caller",
    note = "a worker or a server can only send your error and its report, return `Result<T, (MyError, String)>`",
    note = "types of your own need `#[derive(Pak)]`"
)]
pub trait Answer {}
#[diagnostic::do_not_recommend]
impl<T: Pak> Answer for T {}

#[cfg(aktor_browser_workers)]
#[derive(Clone, Debug, pakke::Pak)]
pub struct WireFailure {
    #[pak(skip)]
    pub failure_id: Option<crate::FailureId>,
    pub cause: super::WorkerCause,
    #[pak(skip)]
    pub data: Option<super::Payload<'static>>,
    pub report: String,
    pub panicked: Option<Box<crate::report::Panicked>>,
}
