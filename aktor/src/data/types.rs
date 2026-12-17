use super::WireShape;
use alloc::{boxed::Box, string::String, vec::Vec};
use er::*;

pub type AktorMsg = alloc::borrow::Cow<'static, str>;

/// Use `#[derive(AktorData)]` for the arguments and results of worker and remote calls.
///
/// When writing an impl by hand, go through [`Writer::write`] and [`Reader::read`] for nested fields so the depth and memory limits still apply.
/// To reject a value in `decode_data`, return `Err(DataError::new("invalid tag"))`.
#[diagnostic::on_unimplemented(
    note = "Derive AktorData for the arguments and result of a worker call."
)]
pub trait AktorData: Sized {
    /// Inline size counted when a collection or enum holds this type, assuming 8 byte pointers.
    const INLINE: usize = super::opaque_size::<Self>();

    /// Extra memory charged per value beyond its wire bytes. You can set this to 0 if those bytes already cover it.
    const MEMORY: usize = Self::INLINE;

    /// When you change a handwritten format or a type you encode in it, bump this so the old format is rejected.
    const VERSION: usize = 0;

    #[doc(hidden)]
    fn wire_shape(shape: &mut WireShape) {
        shape.name("opaque");
    }

    fn encode_data(&self, writer: &mut Writer) -> Result<(), DataError>;

    fn decode_data(reader: &mut Reader<'_>) -> Result<Self, DataError>;

    fn encode_slice(values: &[Self], writer: &mut Writer) -> Result<(), DataError> {
        super::impls::encode_slice(values, writer)
    }

    /// To enforce `#[aktor(max_len = N)]`, reject more than `max` values before allocating.
    fn decode_vec(reader: &mut Reader<'_>, max: usize) -> Result<Vec<Self>, DataError> {
        super::impls::decode_vec(reader, max)
    }

    fn encode_array<const N: usize>(
        values: &[Self; N],
        writer: &mut Writer,
    ) -> Result<(), DataError> {
        values.iter().try_for_each(|value| writer.write(value))
    }

    fn decode_array<const N: usize>(reader: &mut Reader<'_>) -> Result<[Self; N], DataError> {
        super::impls::decode_array(reader)
    }
}

pub struct Values {
    pub count: usize,
    pub limit: usize,
}

pub struct Writer {
    pub(super) bytes: Vec<u8>,
    pub(super) depth: usize,
    pub(super) values: Values,
}

pub struct Reader<'a> {
    pub(crate) memory_limit: usize,
    pub(super) rest: &'a [u8],
    pub(super) total: usize,
    pub(super) depth: usize,
    pub(super) values: Values,
}

#[derive(Er)]
#[er(no_new)]
pub struct DataError {
    #[er(source)]
    pub(super) reason: Box<DataReason>,
}

#[derive(Er)]
pub(crate) enum DataReason {
    MaxLen {
        count: usize,
        max: usize,
        unit: &'static str,
    },
    Depth(usize),
    Values(usize),
    Memory(usize),
    #[cfg(feature = "transport")]
    MemoryDuringDecode {
        limit: usize,
        #[er(source)]
        error: DataError,
    },
    #[cfg(feature = "transport")]
    Trailing(usize),
    IncompleteFixed,
    MissingEndBit,
    CountOverflow,
    BooleanAllocation {
        count: usize,
        #[er(source)]
        error: alloc::collections::TryReserveError,
    },
    NonzeroPadding,
    Infallible,
    ArrayLength,
    Character(u64),
    Boolean(u8),
    OptionTag(u8),
    ResultTag(u8),
    Varint,
    Truncated,
    External {
        #[er(source)]
        error: Box<dyn core::error::Error + Send + Sync>,
        #[er(fmt_skip)]
        report: Option<String>,
    },
    Field {
        ty: &'static str,
        field: &'static str,
        #[er(source)]
        error: DataError,
    },
    EmptyEnum {
        ty: &'static str,
    },
    Variant {
        ty: &'static str,
        tag: usize,
    },
    ZeroFailureId,
    Integer(#[er(source)] core::num::TryFromIntError),
    Utf8(#[er(source)] core::str::Utf8Error),
}
