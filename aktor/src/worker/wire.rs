use crate::dispatch::DataCodec;
#[cfg(any(
    test,
    all(feature = "remote", unix, not(target_family = "wasm")),
    all(feature = "wasm_browser_workers", target_family = "wasm")
))]
use er::*;
use pakke::{Pak, PakError};

#[cfg(any(
    test,
    all(feature = "remote", unix, not(target_family = "wasm")),
    all(feature = "wasm_browser_workers", target_family = "wasm")
))]
#[track_caller]
pub(super) fn codec<T, E: core::error::Error + 'static>(
    result: Result<T, PakError>,
    context: impl FnOnce() -> E,
) -> ErResult<T, E> {
    match result {
        Ok(value) => Ok(value),
        Err(error) => Err(context().er_add(codec_tree(error))),
    }
}

#[cfg(any(
    test,
    all(feature = "remote", unix, not(target_family = "wasm")),
    all(feature = "wasm_browser_workers", target_family = "wasm")
))]
#[track_caller]
pub(super) fn codec_tree(error: PakError) -> ErTree<PakError> {
    let (error, report) = error.into_parts();
    error.er_save("codec", (!report.is_empty()).then_some(report))
}

pub trait Codec<T> {
    const NAME: &'static str;

    fn shape() -> String;
    fn encode(value: &T) -> Result<Vec<u8>, PakError>;
    fn decode(bytes: &[u8]) -> Result<T, PakError>;
}
impl<T, C: Codec<T>> Codec<T> for crate::dispatch::RemoteCodec<C> {
    const NAME: &'static str = C::NAME;

    fn shape() -> String {
        C::shape()
    }

    fn encode(value: &T) -> Result<Vec<u8>, PakError> {
        C::encode(value)
    }

    fn decode(bytes: &[u8]) -> Result<T, PakError> {
        C::decode(bytes)
    }
}

impl<T: Pak> Codec<T> for DataCodec {
    const NAME: &'static str = " [pakke]";

    fn shape() -> String {
        pakke::shape::<T>()
    }

    fn encode(value: &T) -> Result<Vec<u8>, PakError> {
        pakke::encode_value(value)
    }

    fn decode(bytes: &[u8]) -> Result<T, PakError> {
        pakke::decode_value(bytes)
    }
}

#[cfg(all(
    feature = "wasm_browser_workers",
    target_family = "wasm",
    target_os = "unknown"
))]
#[derive(Clone, Debug, pakke::Pak)]
pub struct WireFailure {
    #[pak(skip)]
    pub failure_id: Option<crate::FailureId>,
    pub error: super::WorkerError<Vec<u8>>,
    pub report: String,
}
