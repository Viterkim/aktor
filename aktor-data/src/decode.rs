use super::{AktorData, DataError, MAX_DEPTH, Reader, Unpack, charge, value_budget};
#[cfg(feature = "std")]
use super::{Counting, memory_budget, wire_memory};
use alloc::vec::Vec;

#[cfg(feature = "std")]
#[track_caller]
pub fn decode<T: AktorData>(bytes: &[u8]) -> Result<T, (DataError, String)> {
    match decode_value(bytes) {
        Ok(value) => Ok(value),
        Err(error) => Err(error.reported()),
    }
}

#[cfg(feature = "std")]
pub fn decode_value<T: AktorData>(bytes: &[u8]) -> Result<T, DataError> {
    let counting = Counting::start(memory_budget(bytes.len()));
    let mut reader = Reader {
        memory_limit: counting.limit,
        rest: bytes,
        total: bytes.len(),
        depth: 0,
        values: Default::default(),
    };

    reader.charge(wire_memory(bytes.len()))?;
    match reader.read::<T>() {
        Ok(_) if counting.over() => Err(super::DataReason::Memory(counting.limit).into()),
        Ok(_) if !reader.rest.is_empty() => {
            Err(super::DataReason::Trailing(reader.rest.len()).into())
        }
        Err(error) if counting.over() && !error.over_budget() => {
            Err(super::DataReason::MemoryDuringDecode {
                limit: counting.limit,
                error,
            }
            .into())
        }
        result => result,
    }
}

impl<'a> Reader<'a> {
    #[doc(hidden)]
    pub fn position(&self) -> usize {
        self.total - self.rest.len()
    }

    #[inline]
    pub fn read<T: AktorData>(&mut self) -> Result<T, DataError> {
        self.read_with(T::decode_data)
    }

    #[inline]
    pub(super) fn read_with<T: AktorData>(
        &mut self,
        decode: impl FnOnce(&mut Self) -> Result<T, DataError>,
    ) -> Result<T, DataError> {
        self.read_paying(memory::<T>(), decode)
    }

    #[doc(hidden)]
    #[inline(always)]
    pub fn read_field<T: AktorData, const COLUMNS: bool>(
        &mut self,
        unpack: &mut Unpack<'_>,
    ) -> Result<T, DataError> {
        if COLUMNS && T::ROW.packed {
            return T::decode_row::<true>(self, unpack);
        }

        self.read()
    }

    // The map already paid for the slot, so only charge what comes on top, like the counts in an Arc.
    pub(super) fn read_slot<T: AktorData>(&mut self) -> Result<T, DataError> {
        self.read_paying(memory::<T>().saturating_sub(size_of::<T>()), T::decode_data)
    }

    #[inline]
    fn read_paying<T: AktorData>(
        &mut self,
        bytes: usize,
        decode: impl FnOnce(&mut Self) -> Result<T, DataError>,
    ) -> Result<T, DataError> {
        self.enter()?;

        let value = self.charge(bytes).and_then(|()| decode(self));

        self.depth -= 1;
        value
    }

    #[doc(hidden)]
    #[inline]
    pub fn read_elements<T: AktorData>(
        &mut self,
        count: usize,
        mut decode: impl FnMut(&mut Self) -> Result<T, DataError>,
    ) -> Result<Vec<T>, DataError> {
        if count == 0 {
            return Ok(Vec::new());
        }
        if self.depth >= MAX_DEPTH {
            return Err(super::DataReason::Depth(MAX_DEPTH).into());
        }

        let limit = value_budget(self.total);
        if count > limit.saturating_sub(self.values.count) {
            return Err(super::DataReason::Values(limit).into());
        }

        // Growing a Vec can keep both buffers alive. Pay for every slot before
        // allocating once so nested reads can't spend the same memory.
        self.charge_elements::<T>(count)?;
        let mut values = reserve(count)?;

        self.depth += 1;
        let result = (0..count).try_for_each(|_| {
            self.values.enter(self.position())?;
            values.push(decode(self)?);
            Ok(())
        });

        self.depth -= 1;
        result.map(|()| values)
    }

    #[inline]
    pub(super) fn charge_elements<T: AktorData>(&self, count: usize) -> Result<(), DataError> {
        self.charge(memory::<T>().max(size_of::<T>()).saturating_mul(count))
    }

    #[inline]
    pub(super) fn charge(&self, bytes: usize) -> Result<(), DataError> {
        if charge(bytes) {
            Ok(())
        } else {
            Err(super::DataReason::Memory(self.memory_limit).into())
        }
    }

    #[cfg_attr(not(target_family = "wasm"), inline)]
    fn enter(&mut self) -> Result<(), DataError> {
        if self.depth >= MAX_DEPTH {
            return Err(super::DataReason::Depth(MAX_DEPTH).into());
        }

        // Only count bytes already read so trailing garbage can't buy extra work.
        self.values.enter(self.position())?;
        self.depth += 1;
        Ok(())
    }

    #[inline]
    pub fn byte(&mut self) -> Result<u8, DataError> {
        let (&byte, rest) = self.rest.split_first().ok_or_else(truncated)?;

        self.rest = rest;
        Ok(byte)
    }

    #[inline]
    pub fn take(&mut self, count: usize) -> Result<&'a [u8], DataError> {
        let (taken, rest) = self.rest.split_at_checked(count).ok_or_else(truncated)?;

        self.rest = rest;
        Ok(taken)
    }

    #[inline]
    pub fn array<const N: usize>(&mut self) -> Result<[u8; N], DataError> {
        let (taken, rest) = self.rest.split_first_chunk().ok_or_else(truncated)?;

        self.rest = rest;
        Ok(*taken)
    }

    #[inline]
    pub fn length(&mut self) -> Result<usize, DataError> {
        Ok(usize::try_from(self.unsigned()?)?)
    }

    #[inline]
    pub fn unsigned(&mut self) -> Result<u64, DataError> {
        if let Some((&first, rest)) = self.rest.split_first()
            && first < 0x80
        {
            self.rest = rest;
            return Ok(u64::from(first));
        }

        self.unsigned_long()
    }

    #[inline(never)]
    fn unsigned_long(&mut self) -> Result<u64, DataError> {
        let first = self.byte()?;
        let mut value = u64::from(first & 0x7f);

        for shift in (7..64).step_by(7) {
            let byte = self.byte()?;

            if shift == 63 && byte > 1 {
                break;
            }

            value |= u64::from(byte & 0x7f) << shift;

            if byte < 0x80 {
                if byte == 0 {
                    break;
                }
                return Ok(value);
            }
        }

        Err(DataError::from(super::DataReason::Varint))
    }

    #[inline]
    pub fn signed(&mut self) -> Result<i64, DataError> {
        let value = self.unsigned()?;

        Ok((value >> 1) as i64 ^ -((value & 1) as i64))
    }

    pub fn unsigned_wide(&mut self) -> Result<u128, DataError> {
        let mut value = 0;

        for shift in (0..128).step_by(7) {
            let byte = self.byte()?;

            if shift == 126 && byte > 3 {
                break;
            }

            value |= u128::from(byte & 0x7f) << shift;

            if byte < 0x80 {
                if byte == 0 && shift != 0 {
                    break;
                }
                return Ok(value);
            }
        }

        Err(DataError::from(super::DataReason::Varint))
    }

    pub fn signed_wide(&mut self) -> Result<i128, DataError> {
        let value = self.unsigned_wide()?;

        Ok((value >> 1) as i128 ^ -((value & 1) as i128))
    }

    #[inline]
    pub fn slice(&mut self) -> Result<&'a [u8], DataError> {
        let length = self.length()?;

        self.take(length)
    }
}

fn memory<T: AktorData>() -> usize {
    if T::MEMORY == T::INLINE {
        size_of::<T>()
    } else {
        T::MEMORY
    }
}

pub fn reserve<T>(count: usize) -> Result<Vec<T>, DataError> {
    let mut values = Vec::new();
    if let Err(error) = values.try_reserve_exact(count) {
        return Err(super::DataReason::Allocation { count, error }.into());
    }

    Ok(values)
}

#[cold]
fn truncated() -> DataError {
    DataError::from(super::DataReason::Truncated)
}
