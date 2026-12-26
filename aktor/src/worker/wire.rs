use crate::dispatch::DataCodec;
use er::*;
use pakke::{Encode, Pak, same_program::Sent};

/// Only the report, er would print what's in there a second time for the `PakError`.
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

    /// For another program, so every `max_len` counts.
    fn encode(value: &T) -> Result<Vec<u8>, String>;
    fn decode(bytes: &[u8]) -> Result<T, String>;

    /// Between a page and its worker. They're one program, so no `max_len` counts.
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
        pakke::encode(value).er_report()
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

/// Only says at the function what's wrong with it. Without `do_not_recommend` rustc goes on to the first type inside
/// that isn't Pak, and nobody knows what to do about a missing `Pak` on somebody else's error.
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
    /// Skipped because `SetupFailed` sends it next to this.
    #[pak(skip)]
    pub data: Option<super::Payload<'static>>,
    pub report: String,
    pub panicked: Option<Box<crate::report::Panicked>>,
}
