use super::{DataError, Reader, Writer};
use alloc::vec::Vec;

/// Little endian values back to back, behind their length in bytes. On a little endian machine
/// that's the slice's own memory.
pub fn encode_slice<T: bytemuck::NoUninit, const N: usize>(
    values: &[T],
    writer: &mut Writer,
    bytes: impl Fn(&T) -> [u8; N],
) {
    writer.length(values.len() * N);

    if (cfg!(target_endian = "little") || N == 1)
        && let Ok(raw) = bytemuck::try_cast_slice(values)
    {
        writer.bytes.extend_from_slice(raw);
        return;
    }

    for value in values {
        writer.bytes.extend_from_slice(&bytes(value));
    }
}

pub fn decode_vec<T, const N: usize>(
    reader: &mut Reader<'_>,
    max: usize,
    value: impl Fn([u8; N]) -> T,
) -> Result<Vec<T>, DataError> {
    let (values, tail) = reader.slice()?.as_chunks::<N>();

    if !tail.is_empty() {
        return Err(DataError::from(super::DataReason::IncompleteFixed));
    }

    super::within(values.len(), max, "values")?;
    Ok(collect(values, value))
}

/// On its own, LLVM sees the plain copy and hands it to memcpy. Inlined next to the reader it
/// wrote its own 16 byte loop, about a fifth slower on a misaligned 32 KB vector.
#[inline(never)]
fn collect<T, const N: usize>(values: &[[u8; N]], value: impl Fn([u8; N]) -> T) -> Vec<T> {
    values.iter().map(|bytes| value(*bytes)).collect()
}

pub fn encode_array<T: bytemuck::NoUninit + super::AktorData, const N: usize>(
    values: &[T; N],
    writer: &mut Writer,
) -> Result<(), DataError> {
    if cfg!(target_endian = "little")
        && writer.depth < super::MAX_DEPTH
        && writer.values < super::value_budget(writer.bytes.len())
    {
        writer.bytes.extend_from_slice(bytemuck::cast_slice(values));
        writer.values += N;
        return Ok(());
    }

    values.iter().try_for_each(|value| writer.write(value))
}

pub fn decode_array<T: bytemuck::Pod + super::AktorData + Default, const N: usize>(
    reader: &mut Reader<'_>,
) -> Result<[T; N], DataError> {
    if cfg!(target_endian = "little")
        && reader.depth < super::MAX_DEPTH
        && reader.values < super::value_budget(reader.total - reader.rest.len())
        && let Some((bytes, rest)) = reader.rest.split_at_checked(size_of::<[T; N]>())
    {
        let mut values = [T::default(); N];
        bytemuck::cast_slice_mut(&mut values).copy_from_slice(bytes);
        reader.rest = rest;
        reader.values += N;
        return Ok(values);
    }

    super::impls::copy_array(reader)
}
