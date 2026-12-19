use super::{AktorData, DataError, DataReason, Reader, Writer, decode::reserve};
use alloc::vec::Vec;

const MIN_ROWS: usize = 16;

#[derive(Clone, Copy)]
pub struct Layout {
    pub numbers: usize,
    pub packed: bool,
}
impl Layout {
    pub const PLAIN: Self = Self {
        numbers: 0,
        packed: false,
    };
    pub const NUMBER: Self = Self {
        numbers: 1,
        packed: true,
    };
    pub const BITS: Self = Self {
        numbers: 0,
        packed: true,
    };

    pub const fn fields(fields: &[Self]) -> Self {
        let mut layout = Self::PLAIN;
        let mut index = 0;
        while index < fields.len() {
            layout.numbers += fields[index].numbers;
            layout.packed |= fields[index].packed;
            index += 1;
        }
        layout
    }
}

pub fn fits<T: AktorData>(rows: usize) -> bool {
    T::ROW.packed && rows >= MIN_ROWS
}

#[derive(Default, Clone, Copy)]
struct Stats {
    first: u64,
    last: u64,
    raw: u64,
    deltas: u64,
    count: usize,
    bytes: usize,
}

#[derive(Default)]
pub struct Survey<'a> {
    stats: &'a mut [Stats],
    pub index: usize,
    bits: u64,
    bytes: usize,
    plain_tags: usize,
    pub hint: usize,
}
impl Survey<'_> {
    #[inline(always)]
    pub fn bits(&mut self, width: u32) {
        self.bits += u64::from(width);
        self.plain_tags += 1;
    }

    #[inline]
    pub fn bytes(&mut self, size: usize) {
        self.bytes += size;
    }

    #[inline(always)]
    pub fn number(&mut self, value: u64, bytes: usize) {
        let stats = &mut self.stats[self.index];
        self.index += 1;

        if stats.count == 0 {
            stats.first = value;
        } else {
            stats.deltas |= difference(value, stats.last);
        }

        stats.raw |= value;
        stats.last = value;
        stats.count += 1;
        stats.bytes += bytes;
    }
}

#[inline]
pub fn length(value: u64) -> usize {
    if value < 128 {
        return 1;
    }

    ((64 - value.leading_zeros()) as usize).div_ceil(7)
}

#[inline]
pub fn difference(value: u64, previous: u64) -> u64 {
    let delta = value.wrapping_sub(previous) as i64;
    ((delta << 1) ^ (delta >> 63)) as u64
}

const MAX_WIDTH: u32 = 56;
const DELTA: u8 = 64;

#[derive(Default, Clone, Copy)]
struct Column {
    previous: u64,
    width: u32,
    delta: bool,
}
impl Stats {
    fn plan(&self) -> Column {
        let raw = 64 - (self.raw | 1).leading_zeros();
        let delta = 64 - (self.deltas | 1).leading_zeros();
        let plain = self.bytes as u64 * 8;
        let direct = self.count as u64 * u64::from(raw);
        let differences = self.count as u64 * u64::from(delta) + length(self.first) as u64 * 8;

        if delta <= MAX_WIDTH && differences < direct.min(plain) {
            Column {
                previous: self.first,
                width: delta,
                delta: true,
            }
        } else if raw <= MAX_WIDTH && direct < plain {
            Column {
                previous: 0,
                width: raw,
                delta: false,
            }
        } else {
            Column::default()
        }
    }
}

#[derive(Default)]
pub struct Pack<'a> {
    columns: &'a mut [Column],
    pub index: usize,
    offset: usize,
    word: u64,
    used: u32,
}
impl Pack<'_> {
    #[inline(always)]
    pub fn number(&mut self, writer: &mut Writer, value: u64) -> bool {
        let column = &mut self.columns[self.index];
        self.index += 1;
        if column.width == 0 {
            return false;
        }

        let bits = if column.delta {
            let bits = difference(value, column.previous);
            column.previous = value;
            bits
        } else {
            value
        };

        let width = column.width;
        self.bits(writer, bits, width);
        true
    }

    #[inline(always)]
    pub fn bits(&mut self, writer: &mut Writer, value: u64, width: u32) {
        self.word |= value << self.used;
        self.used += width;

        if self.used >= 64 {
            writer.bytes[self.offset..self.offset + 8].copy_from_slice(&self.word.to_le_bytes());
            self.offset += 8;
            self.used -= 64;
            self.word = value >> (width - self.used);
        }
    }
}

#[derive(Default)]
pub struct Unpack<'a> {
    columns: &'a mut [Column],
    pub index: usize,
    stream: Bits<'a>,
}

#[derive(Default)]
struct Bits<'a> {
    bytes: &'a [u8],
    left: u32,
    word: u64,
}
impl Unpack<'_> {
    #[inline(always)]
    pub fn number(&mut self) -> Result<Option<u64>, DataError> {
        let column = &mut self.columns[self.index];
        self.index += 1;
        if column.width == 0 {
            return Ok(None);
        }

        let bits = self.stream.read(column.width)?;
        if !column.delta {
            return Ok(Some(bits));
        }

        let delta = (bits >> 1) ^ 0u64.wrapping_sub(bits & 1);
        column.previous = column.previous.wrapping_add(delta);
        Ok(Some(column.previous))
    }

    #[inline(always)]
    pub fn bits(&mut self, width: u32) -> Result<u64, DataError> {
        self.stream.read(width)
    }
}

impl Bits<'_> {
    #[inline(always)]
    fn read(&mut self, width: u32) -> Result<u64, DataError> {
        if self.left < width {
            self.refill(width)?;
        }

        let value = self.word & ((1 << width) - 1);
        self.word >>= width;
        self.left -= width;
        Ok(value)
    }

    #[inline(never)]
    fn refill(&mut self, width: u32) -> Result<(), DataError> {
        let take = ((64 - self.left) / 8) as usize;
        let (word, count) = match self.bytes.first_chunk() {
            Some(bytes) => (u64::from_le_bytes(*bytes), take),
            None => {
                let mut bytes = [0; 8];
                bytes[..self.bytes.len()].copy_from_slice(self.bytes);
                (u64::from_le_bytes(bytes), take.min(self.bytes.len()))
            }
        };

        // A partial byte at the top gets ORed in again on the next refill.
        self.word |= word << self.left;
        self.bytes = &self.bytes[count..];
        self.left += (count * 8) as u32;
        if self.left < width {
            return Err(DataReason::Truncated.into());
        }

        Ok(())
    }

    fn finish(self) -> Result<(), DataError> {
        if !self.bytes.is_empty() || self.left >= 8 || self.word != 0 {
            return Err(DataReason::NonzeroPadding.into());
        }

        Ok(())
    }
}

const LOCAL: usize = 16;
const COLUMN_MEMORY: usize = 16;

fn scratch<'a, T: Default + Clone>(
    local: &'a mut [T; LOCAL],
    extra: &'a mut Vec<T>,
    count: usize,
) -> Result<&'a mut [T], DataError> {
    if count <= LOCAL {
        return Ok(&mut local[..count]);
    }

    *extra = reserve(count)?;
    extra.resize(count, T::default());
    Ok(extra)
}

pub fn encode<T: AktorData>(rows: &[T], writer: &mut Writer) -> Result<(), DataError> {
    if writer.plain {
        return plain(rows, writer);
    }

    let count = T::ROW.numbers;
    let mut local = [Stats::default(); LOCAL];
    let mut extra = Vec::new();
    let mut survey = Survey {
        stats: scratch(&mut local, &mut extra, count)?,
        ..Survey::default()
    };
    for row in rows {
        survey.index = 0;
        row.survey_row(&mut survey);
    }

    let mut local = [Column::default(); LOCAL];
    let mut extra = Vec::new();
    let columns = scratch(&mut local, &mut extra, count)?;

    let hint = survey.hint;
    let mut bits = survey.bits;
    let mut size = length(rows.len() as u64) + survey.bytes;
    let mut plain_size = size + 1 + survey.plain_tags;
    for (stats, column) in survey.stats.iter().zip(columns.iter_mut()) {
        *column = stats.plan();
        plain_size += stats.bytes;
        size += 1;
        if column.width == 0 {
            size += stats.bytes;
        } else if column.delta {
            size += length(column.previous);
        }
        bits += stats.count as u64 * u64::from(column.width);
    }

    let packed = usize::try_from(bits.div_ceil(8))?;
    size += packed + length(packed as u64);

    if packed == 0 || size >= plain_size {
        reserve_block(writer, plain_size + hint);
        return plain(rows, writer);
    }

    if count > LOCAL {
        writer.charge(COLUMN_MEMORY * count);
    }
    reserve_block(writer, size + hint);
    writer.length(rows.len());
    writer.length(packed);
    for column in columns.iter() {
        writer
            .bytes
            .push(column.width as u8 | if column.delta { DELTA } else { 0 });
        if column.delta {
            writer.unsigned(column.previous);
        }
    }

    let mut pack = Pack {
        columns,
        offset: writer.position(),
        ..Pack::default()
    };
    let end = pack.offset + packed;
    writer.bytes.resize(end, 0);
    writer.write_elements(rows, |writer, row| {
        pack.index = 0;
        row.encode_row::<true>(writer, &mut pack)
    })?;

    writer.bytes[pack.offset..end].copy_from_slice(&pack.word.to_le_bytes()[..end - pack.offset]);
    Ok(())
}

fn reserve_block(writer: &mut Writer, count: usize) {
    let spare = writer.bytes.capacity() - writer.bytes.len();
    if spare < count {
        writer.bytes.reserve(count + spare);
    }
}

fn plain<T: AktorData>(rows: &[T], writer: &mut Writer) -> Result<(), DataError> {
    writer.length(rows.len());
    writer.length(0);
    writer.write_elements(rows, |writer, row| row.encode_data(writer))
}

pub fn decode<T: AktorData>(reader: &mut Reader<'_>, rows: usize) -> Result<Vec<T>, DataError> {
    let length = reader.length()?;
    if length == 0 {
        if rows > reader.rest.len() {
            return Err(DataReason::Truncated.into());
        }

        return reader.read_elements(rows, T::decode_data);
    }

    const { assert!(size_of::<Column>() <= COLUMN_MEMORY) }
    let count = T::ROW.numbers;
    if count > LOCAL {
        reader.charge(COLUMN_MEMORY * count)?;
    }

    let mut local = [Column::default(); LOCAL];
    let mut extra = Vec::new();
    let columns = scratch(&mut local, &mut extra, count)?;

    for column in columns.iter_mut() {
        let tag = reader.byte()?;
        let width = u32::from(tag & !DELTA);
        let delta = tag & DELTA != 0;
        if width > MAX_WIDTH || (width == 0 && delta) {
            return Err(DataReason::Column.into());
        }

        let previous = if delta { reader.unsigned()? } else { 0 };
        *column = Column {
            previous,
            width,
            delta,
        };
    }

    let mut unpack = Unpack {
        columns,
        stream: Bits {
            bytes: reader.take(length)?,
            ..Bits::default()
        },
        ..Unpack::default()
    };
    let values = reader.read_elements(rows, |reader| {
        unpack.index = 0;
        T::decode_row::<true>(reader, &mut unpack)
    })?;
    unpack.stream.finish()?;
    Ok(values)
}
