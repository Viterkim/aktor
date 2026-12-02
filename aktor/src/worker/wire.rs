use crate::{
    data::{self, AktorData, DataError},
    dispatch::DataCodec,
};
#[cfg(any(
    test,
    all(feature = "remote", unix, not(target_family = "wasm")),
    all(feature = "wasm_browser_workers", target_family = "wasm")
))]
use er::*;

#[cfg(any(
    test,
    all(feature = "remote", unix, not(target_family = "wasm")),
    all(feature = "wasm_browser_workers", target_family = "wasm")
))]
pub(super) fn codec<T, E: core::error::Error + 'static>(
    result: Result<T, DataError>,
    context: impl FnOnce() -> E,
) -> ErResult<T, E> {
    match result {
        Ok(value) => Ok(value),
        Err(error) => Err(context().er_add(crate::report::codec_error(error))),
    }
}

/// Wire format and handshake name used by a remote client and its server.
pub trait Codec<T> {
    const NAME: &'static str;

    #[doc(hidden)]
    fn wire_shape(shape: &mut data::WireShape) {
        shape.name(core::any::type_name::<T>());
    }

    fn encode(value: &T) -> Result<Vec<u8>, DataError>;
    fn decode(bytes: &[u8]) -> Result<T, DataError>;
}
// Same bytes and same handshake name as the codec it wraps.
impl<T, C: Codec<T>> Codec<T> for crate::dispatch::RemoteCodec<C> {
    const NAME: &'static str = C::NAME;

    fn wire_shape(shape: &mut data::WireShape) {
        C::wire_shape(shape);
    }

    fn encode(value: &T) -> Result<Vec<u8>, DataError> {
        C::encode(value)
    }

    fn decode(bytes: &[u8]) -> Result<T, DataError> {
        C::decode(bytes)
    }
}

impl<T: AktorData> Codec<T> for DataCodec {
    const NAME: &'static str = " [aktor-data]";

    fn wire_shape(shape: &mut data::WireShape) {
        shape.ty::<T>();
    }

    fn encode(value: &T) -> Result<Vec<u8>, DataError> {
        data::encode_value(value)
    }

    fn decode(bytes: &[u8]) -> Result<T, DataError> {
        data::decode_value(bytes)
    }
}

#[cfg(all(
    feature = "wasm_browser_workers",
    target_family = "wasm",
    target_os = "unknown"
))]
#[derive(Clone, Debug, aktor_macros::AktorData)]
pub struct WireFailure {
    #[aktor(skip)]
    pub failure_id: Option<crate::FailureId>,
    pub error: super::WorkerError<Vec<u8>>,
    pub report: String,
}
