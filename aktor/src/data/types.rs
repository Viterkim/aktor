use super::WireShape;
use alloc::{boxed::Box, string::String, vec::Vec};
use er::*;

/// Error text that crosses a worker. Literals go in as they are, the far side decodes it owned.
pub type AktorMsg = alloc::borrow::Cow<'static, str>;

/// The wire representation of a worker argument or result.
///
/// `#[derive(AktorData)]` writes the Rust fields and variants in order, nothing else.
/// `#[aktor(skip)]` omits a field and restores `Default::default()` when decoding it.
/// `#[aktor(max_len = N)]` on a `Vec`, `String` or boxed slice refuses anything longer, and the
/// receiver says no before it builds the field, so a size cap never needs a hand-written impl.
/// Packed structs copy each encoded field before borrowing it, so those fields must be `Copy`.
///
/// Writing one by hand is just calling [`Writer::write`] and [`Reader::read`] on the parts
/// in the same order. Those two keep the limits, so go through them for anything nested.
#[diagnostic::on_unimplemented(
    note = "Derive AktorData for the arguments and result of a worker call."
)]
pub trait AktorData: Sized {
    /// Inline storage counted when a collection or enum holds this type. Handwritten types
    /// with a platform-specific layout can give their size in an eight-byte-pointer layout.
    const INLINE: usize = super::opaque_size::<Self>();

    /// Memory a value takes beyond what its own bytes pay for, counted against the message's
    /// size. With the default, the sender budgets for the peer's layout and the receiver
    /// counts its own size. Types whose bytes already cover the cost, like integers and
    /// strings, set 0.
    const MEMORY: usize = Self::INLINE;

    #[doc(hidden)]
    fn wire_shape(shape: &mut WireShape) {
        shape.name("opaque");
    }

    fn encode_data(&self, writer: &mut Writer) -> Result<(), DataError>;

    fn decode_data(reader: &mut Reader<'_>) -> Result<Self, DataError>;

    /// Encode consecutive values in wire order.
    fn encode_slice(values: &[Self], writer: &mut Writer) -> Result<(), DataError> {
        super::impls::encode_slice(values, writer)
    }

    /// Refuses more than `max` values before building any of them, that's what
    /// `#[aktor(max_len)]` checks with. Everything else passes `usize::MAX`.
    fn decode_vec(reader: &mut Reader<'_>, max: usize) -> Result<Vec<Self>, DataError> {
        super::impls::decode_vec(reader, max)
    }

    /// Encode a fixed array without a length prefix.
    fn encode_array<const N: usize>(
        values: &[Self; N],
        writer: &mut Writer,
    ) -> Result<(), DataError> {
        values.iter().try_for_each(|value| writer.write(value))
    }

    /// Decode a fixed array of the declared length.
    fn decode_array<const N: usize>(reader: &mut Reader<'_>) -> Result<[Self; N], DataError> {
        super::impls::decode_array(reader)
    }
}

/// The bytes of one message on their way out. The counters keep the encoder as strict as the
/// decoder will be, so the sender hears about a message that would be refused.
pub struct Writer {
    pub(super) bytes: Vec<u8>,
    pub(super) depth: usize,
    pub(super) values: usize,
}

pub struct Reader<'a> {
    pub(crate) memory_limit: usize,
    pub(super) rest: &'a [u8],
    /// The whole message, the value budget follows how much of it has been read.
    pub(super) total: usize,
    pub(super) depth: usize,
    pub(super) values: usize,
}

#[derive(Er)]
#[er(no_new)]
pub struct DataError {
    #[er(source)]
    pub reason: Box<DataReason>,
}

#[derive(Er)]
pub enum DataReason {
    MaxLen {
        count: usize,
        max: usize,
        unit: &'static str,
    },
    Depth(usize),
    Values(usize),
    Memory(usize),
    MemoryDuringDecode {
        limit: usize,
        #[er(source)]
        error: DataError,
    },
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
