#![deny(unsafe_code)]
#![cfg_attr(not(feature = "std"), no_std)]
#![doc = include_str!("../README.md")]

extern crate alloc;
extern crate self as aktor_data;
#[doc(hidden)]
pub extern crate self as data;

mod bits;
mod columns;
mod decode;
mod encode;
mod fixed;
mod impls;
mod types;

#[cfg(feature = "macros")]
pub use aktor_macros::AktorData;
#[doc(hidden)]
pub use columns::{Layout, Pack, Survey, Unpack};
#[cfg(feature = "std")]
pub use decode::decode;
#[cfg(feature = "std")]
#[doc(hidden)]
pub use decode::decode_value;
#[cfg(feature = "std")]
pub use encode::encode;
#[cfg(feature = "std")]
#[doc(hidden)]
pub use encode::encode_value;
#[doc(hidden)]
pub use impls::WireShape;
pub(crate) use types::DataReason;
pub use types::{AktorData, AktorMsg, DataError, Reader, Writer};

#[cfg(feature = "std")]
use core::cell::Cell;

const MAX_DEPTH: usize = 128;

// Assume every native word could be an 8 byte pointer on the receiver.
#[doc(hidden)]
pub const fn opaque_size<T>() -> usize {
    core::mem::size_of::<T>().saturating_mul(8 / core::mem::size_of::<usize>())
}

#[doc(hidden)]
pub const fn aggregate_size<T>(variants: &[&[usize]]) -> usize {
    let align = core::mem::align_of::<T>();
    let max_align = if align > 16 { align } else { 16 };
    let mut largest = core::mem::size_of::<T>();
    let mut variant = 0;

    let tag = match variants.len() {
        0 | 1 => 0usize,
        2..=256 => 1,
        257..=65536 => 2,
        _ => 4,
    };
    while variant < variants.len() {
        let fields = variants[variant];
        let mut size = tag;
        let mut alignment = align;
        let mut index = 0;

        while index < fields.len() {
            let field = fields[index];
            if field != 0 {
                let mut padding = 1 << field.trailing_zeros();
                if padding > max_align {
                    padding = max_align;
                }

                size = align_size(size, padding).saturating_add(field);
                if padding > alignment {
                    alignment = padding;
                }
            }
            index += 1;
        }

        size = align_size(size, alignment);
        if size > largest {
            largest = size;
        }
        variant += 1;
    }

    largest
}

const fn align_size(size: usize, align: usize) -> usize {
    match size.checked_next_multiple_of(align) {
        Some(padded) => padded,
        None => usize::MAX,
    }
}

fn value_budget(bytes: usize) -> usize {
    bytes.saturating_mul(64).saturating_add(512)
}

#[cfg(feature = "std")]
pub fn memory_budget(bytes: usize) -> usize {
    bytes.saturating_mul(256).saturating_add(8 << 20)
}

// Charge the whole input once for strings and fixed width slices. Packed bools
// expand the most, to eight bytes per input byte.
#[cfg(feature = "std")]
fn wire_memory(bytes: usize) -> usize {
    bytes.saturating_mul(8)
}

#[cfg(feature = "std")]
std::thread_local! {
    static LEFT: Cell<usize> = const { Cell::new(IDLE) };
    // On a successful `charge` we can leave this flag alone and just update LEFT.
    static OVER: Cell<bool> = const { Cell::new(false) };
}

#[cfg(feature = "std")]
const IDLE: usize = usize::MAX;

#[cfg(not(feature = "std"))]
#[inline]
fn charge(_size: usize) -> bool {
    true
}

#[cfg(feature = "std")]
#[inline]
fn charge(size: usize) -> bool {
    if size == 0 {
        return true;
    }

    LEFT.with(|left| {
        let current = left.get();

        if current == IDLE {
            return true;
        }

        match current.checked_sub(size) {
            Some(rest) => {
                left.set(rest);
                true
            }
            None => {
                OVER.with(|over| over.set(true));
                false
            }
        }
    })
}

#[doc(hidden)]
#[diagnostic::on_unimplemented(
    message = "`{Self}` has to be Copy to sit in a packed struct that derives AktorData",
    label = "copied out of the packed struct before it's encoded",
    note = "a packed field can sit off its alignment, so it can't be borrowed in place. make it Copy or remove the packed representation"
)]
pub trait PackedField: Copy {}
impl<T: Copy> PackedField for T {}

#[doc(hidden)]
#[diagnostic::on_unimplemented(
    message = "`max_len` works on `Vec`, `String`, `ArrayVec`, `ArrayString` and slices or strings in `Box`, `Arc` or `Cow`",
    label = "`{Self}` isn't one of them"
)]
pub trait AktorMaxLen: sealed::Sealed + AktorData {
    fn decode_max(reader: &mut Reader<'_>, max: usize) -> Result<Self, DataError>;

    fn decode_max_row(
        reader: &mut Reader<'_>,
        _: &mut Unpack<'_>,
        max: usize,
    ) -> Result<Self, DataError> {
        Self::decode_max(reader, max)
    }

    const UNIT: &'static str = "values";

    fn max_len_count(&self) -> usize;
}

// This is sealed because the derived code relies on `decode_max` to enforce `max_len`.
mod sealed {
    pub trait Sealed {}
}

#[doc(hidden)]
#[inline]
pub fn field<T>(
    result: Result<T, DataError>,
    ty: &'static str,
    field: &'static str,
) -> Result<T, DataError> {
    match result {
        Ok(value) => Ok(value),
        Err(error) => Err(error.field(ty, field)),
    }
}

#[doc(hidden)]
#[inline]
pub fn write_max<T: AktorData + AktorMaxLen>(
    writer: &mut Writer,
    value: &T,
    max: usize,
) -> Result<(), DataError> {
    within(value.max_len_count(), max, T::UNIT)?;

    writer.write(value)
}

#[doc(hidden)]
#[inline]
pub fn read_max<T: AktorData + AktorMaxLen>(
    reader: &mut Reader<'_>,
    max: usize,
) -> Result<T, DataError> {
    reader.read_with(|reader| T::decode_max(reader, max))
}

#[doc(hidden)]
#[inline]
pub fn read_max_field<T: AktorMaxLen, const COLUMNS: bool>(
    reader: &mut Reader<'_>,
    columns: &mut Unpack<'_>,
    max: usize,
) -> Result<T, DataError> {
    if COLUMNS && T::ROW.packed {
        return T::decode_max_row(reader, columns, max);
    }

    read_max(reader, max)
}

#[doc(hidden)]
#[inline]
pub fn check_max<T: AktorMaxLen>(value: &T, max: usize) -> Result<(), DataError> {
    within(value.max_len_count(), max, T::UNIT)
}

#[inline]
fn within(count: usize, max: usize, unit: &'static str) -> Result<(), DataError> {
    if count > max {
        return Err(over_max_len(count, max, unit));
    }

    Ok(())
}

#[cold]
fn over_max_len(count: usize, max: usize, unit: &'static str) -> DataError {
    DataReason::MaxLen { count, max, unit }.into()
}

#[doc(hidden)]
#[inline]
pub fn write_packed<T: AktorData + PackedField>(
    writer: &mut Writer,
    field: T,
) -> Result<(), DataError> {
    writer.write(&field)
}

#[cfg(feature = "std")]
struct Counting {
    limit: usize,
    outer: usize,
    over: bool,
    shared: bool,
}
#[cfg(feature = "std")]
impl Counting {
    #[inline]
    fn start(own: usize) -> Self {
        let outer = LEFT.get();
        let limit = outer.min(own).min(IDLE - 1);

        LEFT.set(limit);
        Self {
            limit,
            outer,
            over: OVER.replace(false),
            shared: outer <= own,
        }
    }

    #[inline]
    fn over(&self) -> bool {
        OVER.get()
    }
}
#[cfg(feature = "std")]
impl Drop for Counting {
    #[inline]
    fn drop(&mut self) {
        let left = match self.outer {
            IDLE => IDLE,
            outer => outer - (self.limit - LEFT.get()),
        };

        LEFT.set(left);
        OVER.set(self.over || (self.shared && self.over()));
    }
}
