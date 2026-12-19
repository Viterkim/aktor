use super::{DataError, Reader, Writer, decode::reserve};
use alloc::vec::Vec;

// 8 bools per byte, with a sentinel bit after the last one so we don't need a separate count.
pub fn encode_slice(values: &[bool], writer: &mut Writer) {
    if values.is_empty() {
        writer.length(0);
        return;
    }

    let length = values.len() / 8 + 1;

    writer.length(length);
    writer.bytes.reserve(length);

    let (chunks, tail) = values.as_chunks::<8>();

    writer.bytes.extend(chunks.iter().map(|chunk| pack(chunk)));
    writer.bytes.push(pack(tail) | 1 << tail.len());
}

pub fn decode_vec(reader: &mut Reader<'_>, max: usize) -> Result<Vec<bool>, DataError> {
    let Some((&last, bytes)) = reader.slice()?.split_last() else {
        return Ok(Vec::new());
    };

    if last == 0 {
        return Err(DataError::from(super::DataReason::MissingEndBit));
    }

    let remaining = 7 - last.leading_zeros() as usize;

    if bytes.is_empty() && remaining == 0 {
        return Err(DataError::new("an empty bool list has no end bit"));
    }

    let count = bytes
        .len()
        .checked_mul(8)
        .and_then(|count| count.checked_add(remaining))
        .ok_or_else(|| DataError::from(super::DataReason::CountOverflow))?;
    super::within(count, max, "values")?;

    let mut values = reserve(count)?;
    values.resize(count - remaining, false);
    for (chunk, &byte) in values.as_chunks_mut::<8>().0.iter_mut().zip(bytes) {
        *chunk = UNPACK[usize::from(byte)];
    }

    values.extend_from_slice(&UNPACK[usize::from(last)][..remaining]);
    Ok(values)
}

pub fn encode_array<const N: usize>(values: &[bool; N], writer: &mut Writer) {
    writer.bytes.extend(values.chunks(8).map(pack));
}

pub fn decode_array<const N: usize>(reader: &mut Reader<'_>) -> Result<[bool; N], DataError> {
    let mut values = [false; N];
    let bytes = reader.take(N.div_ceil(8))?;

    for (chunk, byte) in values.chunks_mut(8).zip(bytes) {
        if chunk.len() < 8 && byte >> chunk.len() != 0 {
            return Err(DataError::from(super::DataReason::NonzeroPadding));
        }

        for (bit, value) in chunk.iter_mut().enumerate() {
            *value = byte & (1 << bit) != 0;
        }
    }

    Ok(values)
}

fn pack(values: &[bool]) -> u8 {
    if let &[a, b, c, d, e, f, g, h] = values {
        let bytes = [a, b, c, d, e, f, g, h].map(u8::from);
        let word = u64::from_le_bytes(bytes);

        // Each byte holds one bit. Multiplication gathers them into the top byte.
        return (word.wrapping_mul(0x0102_0408_1020_4080) >> 56) as u8;
    }

    values
        .iter()
        .enumerate()
        .fold(0_u8, |byte, (bit, value)| byte | (u8::from(*value) << bit))
}

static UNPACK: [[bool; 8]; 256] = {
    let mut table = [[false; 8]; 256];
    let mut byte = 0;
    while byte < table.len() {
        let mut bit = 0;
        while bit < 8 {
            table[byte][bit] = byte & (1 << bit) != 0;
            bit += 1;
        }

        byte += 1;
    }

    table
};
