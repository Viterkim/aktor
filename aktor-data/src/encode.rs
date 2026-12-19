use super::{AktorData, DataError, MAX_DEPTH, Pack, Writer};
#[cfg(feature = "std")]
use super::{memory_budget, wire_memory};
#[cfg(feature = "std")]
use alloc::vec::Vec;

#[cfg(feature = "std")]
#[track_caller]
pub fn encode<T: AktorData>(value: &T) -> Result<Vec<u8>, (DataError, String)> {
    match encode_value(value) {
        Ok(value) => Ok(value),
        Err(error) => Err(error.reported()),
    }
}

#[cfg(feature = "std")]
pub fn encode_value<T: AktorData>(value: &T) -> Result<Vec<u8>, DataError> {
    encode_lists(value, false)
}

#[cfg(feature = "std")]
fn encode_lists<T: AktorData>(value: &T, plain: bool) -> Result<Vec<u8>, DataError> {
    let mut writer = Writer {
        plain,
        memory: 0,
        bytes: Vec::with_capacity(value.initial_capacity()),
        depth: 0,
        values: Default::default(),
    };

    if let Err(error) = writer.write(value) {
        drop(writer);
        return retry(value, plain, error);
    }

    let limit = memory_budget(writer.bytes.len());
    writer.charge(wire_memory(writer.bytes.len()));
    if writer.memory == usize::MAX || writer.memory > limit {
        drop(writer);
        return retry(value, plain, super::DataReason::Memory(limit).into());
    }

    Ok(writer.bytes)
}

// A packed list can be too small to pay for its rows on the other end, plain rows buy more.
#[cfg(feature = "std")]
#[cold]
#[inline(never)]
fn retry<T: AktorData>(value: &T, plain: bool, error: DataError) -> Result<Vec<u8>, DataError> {
    if plain || !error.over_budget() {
        return Err(error);
    }

    encode_lists(value, true)
}

impl Writer {
    #[doc(hidden)]
    #[inline(always)]
    pub fn write_field<T: AktorData, const COLUMNS: bool>(
        &mut self,
        value: &T,
        pack: &mut Pack<'_>,
    ) -> Result<(), DataError> {
        if COLUMNS && T::ROW.packed {
            return value.encode_row::<true>(self, pack);
        }

        self.write(value)
    }

    #[inline]
    pub(super) fn charge(&mut self, size: usize) {
        self.memory = self.memory.saturating_add(size);
    }

    #[doc(hidden)]
    pub fn position(&self) -> usize {
        self.bytes.len()
    }

    #[inline]
    pub fn write<T: AktorData>(&mut self, value: &T) -> Result<(), DataError> {
        self.write_paying(T::MEMORY, value)
    }

    pub(super) fn write_slot<T: AktorData>(&mut self, value: &T) -> Result<(), DataError> {
        self.write_paying(T::MEMORY.saturating_sub(T::INLINE), value)
    }

    #[inline]
    fn write_paying<T: AktorData>(&mut self, bytes: usize, value: &T) -> Result<(), DataError> {
        self.enter()?;
        self.charge(bytes);
        let result = value.encode_data(self);

        self.depth -= 1;
        result
    }

    #[doc(hidden)]
    #[inline]
    pub fn write_elements<T: AktorData>(
        &mut self,
        values: &[T],
        mut encode: impl FnMut(&mut Self, &T) -> Result<(), DataError>,
    ) -> Result<(), DataError> {
        if values.is_empty() {
            return Ok(());
        }
        if self.depth >= MAX_DEPTH {
            return Err(super::DataReason::Depth(MAX_DEPTH).into());
        }

        self.charge(T::INLINE.max(T::MEMORY).saturating_mul(values.len()));
        self.depth += 1;
        let result = values.iter().try_for_each(|value| {
            self.values.enter(self.position())?;
            encode(self, value)
        });

        self.depth -= 1;
        result
    }

    #[cfg_attr(not(target_family = "wasm"), inline)]
    fn enter(&mut self) -> Result<(), DataError> {
        if self.depth >= MAX_DEPTH {
            return Err(super::DataReason::Depth(MAX_DEPTH).into());
        }

        self.values.enter(self.position())?;
        self.depth += 1;
        Ok(())
    }

    #[inline]
    pub fn length(&mut self, length: usize) {
        self.unsigned(length as u64);
    }

    #[inline]
    pub fn unsigned(&mut self, value: u64) {
        if value < 0x80 {
            self.bytes.push(value as u8);
            return;
        }

        self.unsigned_long(value);
    }

    #[inline(never)]
    fn unsigned_long(&mut self, mut value: u64) {
        if self.bytes.capacity() - self.bytes.len() < 10 {
            self.bytes.reserve(super::columns::length(value));
        }

        while value >= 0x80 {
            self.bytes.push(value as u8 | 0x80);
            value >>= 7;
        }

        self.bytes.push(value as u8);
    }

    #[inline]
    pub fn signed(&mut self, value: i64) {
        self.unsigned(((value << 1) ^ (value >> 63)) as u64);
    }

    #[inline]
    pub fn unsigned_wide(&mut self, mut value: u128) {
        while value >= 0x80 {
            self.bytes.push(value as u8 | 0x80);
            value >>= 7;
        }

        self.bytes.push(value as u8);
    }

    #[inline]
    pub fn signed_wide(&mut self, value: i128) {
        self.unsigned_wide(((value << 1) ^ (value >> 127)) as u128);
    }

    #[inline]
    pub fn slice(&mut self, bytes: &[u8]) {
        self.length(bytes.len());
        self.bytes.extend_from_slice(bytes);
    }
}
