use super::types::{DataReason, Values};
use super::{
    AktorData, AktorMaxLen, DataError, Layout, Pack, Reader, Survey, Unpack, Writer, bits, columns,
    fixed, sealed::Sealed,
};
#[cfg(target_has_atomic = "ptr")]
use alloc::sync::Arc;
use alloc::{
    borrow::Cow,
    boxed::Box,
    collections::{BTreeMap, BTreeSet, VecDeque},
    string::String,
    vec::Vec,
};
#[cfg(feature = "arrayvec")]
use arrayvec::{ArrayString, ArrayVec};
use core::any::type_name;
#[cfg(feature = "std")]
use core::hash::{BuildHasher, Hash};
use core::net::{IpAddr, Ipv4Addr, Ipv6Addr};
#[cfg(feature = "std")]
use er::*;
#[cfg(not(target_has_atomic = "ptr"))]
use portable_atomic_util::Arc;
#[cfg(feature = "std")]
use std::collections::{HashMap, HashSet};
#[cfg(feature = "uuid")]
use uuid::Uuid;

impl Default for Values {
    fn default() -> Self {
        Self {
            count: 0,
            limit: super::value_budget(0),
        }
    }
}

impl Values {
    #[inline]
    pub fn enter(&mut self, bytes: usize) -> Result<(), DataError> {
        // The limit can only go up as we read, so there's no need to recalculate it until we hit it.
        if self.count >= self.limit {
            return self.extend(bytes);
        }

        self.count += 1;
        Ok(())
    }

    #[cold]
    fn extend(&mut self, bytes: usize) -> Result<(), DataError> {
        self.limit = super::value_budget(bytes);
        self.count = self.count.checked_add(1).ok_or(DataReason::CountOverflow)?;

        if self.count > self.limit {
            return Err(DataReason::Values(self.limit).into());
        }

        Ok(())
    }
}

// Bump this when a value gets different bytes than in the last release. A handwritten
// impl hides the lists inside it, so its hash stays the same when their layout changes.
const FORMAT: usize = 1;

pub struct WireShape {
    pub hash: u64,
    active: Vec<&'static str>,
}
impl Default for WireShape {
    fn default() -> Self {
        let mut shape = Self {
            hash: 0xcbf29ce484222325,
            active: Vec::new(),
        };

        shape.usize(FORMAT);
        shape
    }
}
impl WireShape {
    pub fn name(&mut self, name: &str) {
        for byte in name.bytes() {
            self.byte(byte);
        }
        self.byte(0xff);
    }

    pub fn unit_variants(&mut self, names: &[&str]) {
        self.name("enum");

        for name in names {
            self.name("variant");
            self.name(name);
            self.name("");
        }
    }

    pub fn usize(&mut self, value: usize) {
        self.byte(3);
        for byte in (value as u64).to_le_bytes() {
            self.byte(byte);
        }
    }

    pub fn ty<T: AktorData>(&mut self) {
        if let Some(depth) = self.enter(type_name::<T>()) {
            self.usize(T::VERSION);
            // With repr(packed) on one side only, everything else in the hash is the same.
            if T::ROW.packed {
                self.name("columns");
            }
            T::wire_shape(self);
            self.active.truncate(depth);
            self.byte(2);
        }
    }

    fn enter(&mut self, name: &'static str) -> Option<usize> {
        self.byte(0);
        self.name(name);
        if self.active.contains(&name) {
            self.byte(1);
            return None;
        }

        let depth = self.active.len();
        self.active.push(name);
        Some(depth)
    }

    fn byte(&mut self, byte: u8) {
        self.hash ^= u64::from(byte);
        self.hash = self.hash.wrapping_mul(0x100000001b3);
    }
}

impl DataError {
    #[cold]
    pub fn new(error: impl Into<Box<dyn core::error::Error + Send + Sync>>) -> Self {
        DataReason::External {
            error: error.into(),
            report: None,
        }
        .into()
    }

    #[doc(hidden)]
    #[cold]
    pub fn field(self, ty: &'static str, field: &'static str) -> Self {
        DataReason::Field {
            ty,
            field,
            error: self,
        }
        .into()
    }

    #[doc(hidden)]
    #[cold]
    pub fn empty_enum<T>() -> Self {
        DataReason::EmptyEnum {
            ty: type_name::<T>(),
        }
        .into()
    }

    #[doc(hidden)]
    #[cold]
    pub fn variant<T>(tag: usize) -> Self {
        DataReason::Variant {
            ty: type_name::<T>(),
            tag,
        }
        .into()
    }

    #[cfg(feature = "std")]
    pub(super) fn over_budget(&self) -> bool {
        let mut reason = self.reason.as_ref();
        while let DataReason::Field { error, .. } = reason {
            reason = &error.reason;
        }
        matches!(reason, DataReason::Memory(_) | DataReason::Values(_))
    }

    #[doc(hidden)]
    pub fn into_parts(mut self) -> (Self, String) {
        let mut reason = self.reason.as_mut();
        let report = loop {
            match reason {
                DataReason::Field { error, .. } => reason = &mut error.reason,
                #[cfg(feature = "std")]
                DataReason::MemoryDuringDecode { error, .. } => reason = &mut error.reason,
                DataReason::External { report, .. } => break report.take().unwrap_or_default(),
                _ => break String::new(),
            }
        };
        (self, report)
    }

    #[cfg(feature = "std")]
    #[doc(hidden)]
    #[track_caller]
    pub fn into_tree(self) -> ErTree<Self> {
        let (error, report) = self.into_parts();
        error.er_save("codec", (!report.is_empty()).then_some(report))
    }

    #[cfg(feature = "std")]
    #[track_caller]
    pub(super) fn reported(self) -> (Self, String) {
        self.into_tree().er_split()
    }
}

impl<E: core::error::Error + Send + Sync + 'static> From<(E, String)> for DataError {
    fn from((error, report): (E, String)) -> Self {
        DataReason::External {
            error: Box::new(error),
            report: Some(report),
        }
        .into()
    }
}
impl From<core::num::TryFromIntError> for DataError {
    fn from(error: core::num::TryFromIntError) -> Self {
        Self {
            reason: Box::new(DataReason::Integer(error)),
        }
    }
}
impl From<core::convert::Infallible> for DataError {
    fn from(error: core::convert::Infallible) -> Self {
        match error {}
    }
}
impl From<core::str::Utf8Error> for DataError {
    #[cold]
    fn from(error: core::str::Utf8Error) -> Self {
        Self {
            reason: Box::new(DataReason::Utf8(error)),
        }
    }
}

impl From<DataReason> for DataError {
    #[cold]
    fn from(reason: DataReason) -> Self {
        Self {
            reason: Box::new(reason),
        }
    }
}

impl AktorData for core::num::NonZeroUsize {
    const INLINE: usize = 8;
    const MEMORY: usize = usize::MEMORY;

    fn encode_data(&self, writer: &mut Writer) -> Result<(), DataError> {
        self.get().encode_data(writer)
    }

    fn decode_data(reader: &mut Reader<'_>) -> Result<Self, DataError> {
        let value = usize::decode_data(reader)?;
        Ok(Self::try_from(value)?)
    }
}

impl AktorData for core::convert::Infallible {
    fn encode_data(&self, _: &mut Writer) -> Result<(), DataError> {
        match *self {}
    }

    fn decode_data(_: &mut Reader<'_>) -> Result<Self, DataError> {
        Err(DataError::from(super::DataReason::Infallible))
    }
}

pub fn encode_slice<T: AktorData>(values: &[T], writer: &mut Writer) -> Result<(), DataError> {
    if columns::fits::<T>(values.len()) {
        return columns::encode(values, writer);
    }

    writer.length(values.len());
    writer.write_elements(values, |writer, value| value.encode_data(writer))
}

pub fn decode_vec<T: AktorData>(reader: &mut Reader<'_>, max: usize) -> Result<Vec<T>, DataError> {
    let count = reader.length()?;
    super::within(count, max, "values")?;

    if columns::fits::<T>(count) {
        return columns::decode(reader, count);
    }

    reader.read_elements(count, T::decode_data)
}

// Each of these types needs at least one byte, even an empty string.
#[inline]
fn decode_leaves<T: AktorData>(reader: &mut Reader<'_>, max: usize) -> Result<Vec<T>, DataError> {
    let count = reader.length()?;
    super::within(count, max, "values")?;

    if count > reader.rest.len() {
        return Err(DataReason::Truncated.into());
    }

    reader.read_elements(count, T::decode_data)
}

pub fn decode_array<T: AktorData, const N: usize>(
    reader: &mut Reader<'_>,
) -> Result<[T; N], DataError> {
    let values = reader.read_elements(N, T::decode_data)?;

    match values.try_into() {
        Ok(array) => Ok(array),
        Err(_) => Err(DataError::from(super::DataReason::ArrayLength)),
    }
}

pub(super) fn copy_array<T: AktorData + Copy + Default, const N: usize>(
    reader: &mut Reader<'_>,
) -> Result<[T; N], DataError> {
    let mut values = [T::default(); N];

    for value in &mut values {
        *value = reader.read()?;
    }

    Ok(values)
}

impl AktorData for () {
    const INLINE: usize = core::mem::size_of::<Self>();
    const MEMORY: usize = 0;

    fn encode_data(&self, _: &mut Writer) -> Result<(), DataError> {
        Ok(())
    }

    fn decode_data(_: &mut Reader<'_>) -> Result<Self, DataError> {
        Ok(())
    }

    fn decode_array<const N: usize>(reader: &mut Reader<'_>) -> Result<[Self; N], DataError> {
        copy_array(reader)
    }
}

macro_rules! integer_column {
    ($wide:ty, $size:expr) => {
        const ROW: Layout = Layout::NUMBER;

        #[inline]
        fn survey_row(&self, survey: &mut Survey<'_>) {
            let value = *self as u64;
            let bytes = if $size == 1 {
                1
            } else if <$wide>::MIN == 0 {
                columns::length(value)
            } else {
                columns::length(columns::difference(value, 0))
            };

            survey.number(value, bytes);
        }

        #[inline(always)]
        fn encode_row<const COLUMNS: bool>(
            &self,
            writer: &mut Writer,
            pack: &mut Pack<'_>,
        ) -> Result<(), DataError> {
            if !pack.number(writer, *self as u64) {
                self.encode_data(writer)?;
            }

            Ok(())
        }

        #[inline(always)]
        fn decode_row<const COLUMNS: bool>(
            reader: &mut Reader<'_>,
            unpack: &mut Unpack<'_>,
        ) -> Result<Self, DataError> {
            match unpack.number()? {
                Some(value) => Ok(Self::try_from(value as $wide)?),
                None => Self::decode_data(reader),
            }
        }
    };
}

macro_rules! unsigned {
    ($($ty:ty => $size:expr),* $(,)?) => { $(
        impl AktorData for $ty {
            const INLINE: usize = $size;
            const MEMORY: usize = 0;
            integer_column!(u64, $size);

            #[inline]
            fn encode_data(&self, writer: &mut Writer) -> Result<(), DataError> {
                writer.unsigned(*self as u64);
                Ok(())
            }

            #[inline]
            fn decode_data(reader: &mut Reader<'_>) -> Result<Self, DataError> {
                Ok(Self::try_from(reader.unsigned()?)?)
            }

            fn decode_array<const N: usize>(reader: &mut Reader<'_>) -> Result<[Self; N], DataError> {
                copy_array(reader)
            }
        }
    )* };
}
unsigned!(u16 => 2, u32 => 4, u64 => 8, usize => 8);

macro_rules! signed {
    ($($ty:ty => $size:expr),* $(,)?) => { $(
        impl AktorData for $ty {
            const INLINE: usize = $size;
            const MEMORY: usize = 0;
            integer_column!(i64, $size);

            #[inline]
            fn encode_data(&self, writer: &mut Writer) -> Result<(), DataError> {
                writer.signed(*self as i64);
                Ok(())
            }

            #[inline]
            fn decode_data(reader: &mut Reader<'_>) -> Result<Self, DataError> {
                Ok(Self::try_from(reader.signed()?)?)
            }

            fn decode_array<const N: usize>(reader: &mut Reader<'_>) -> Result<[Self; N], DataError> {
                copy_array(reader)
            }
        }
    )* };
}
signed!(i16 => 2, i32 => 4, i64 => 8, isize => 8);

impl AktorData for u128 {
    const INLINE: usize = core::mem::size_of::<Self>();
    const MEMORY: usize = 0;

    fn encode_data(&self, writer: &mut Writer) -> Result<(), DataError> {
        writer.unsigned_wide(*self);
        Ok(())
    }

    fn decode_data(reader: &mut Reader<'_>) -> Result<Self, DataError> {
        reader.unsigned_wide()
    }

    fn decode_array<const N: usize>(reader: &mut Reader<'_>) -> Result<[Self; N], DataError> {
        copy_array(reader)
    }
}

impl AktorData for i128 {
    const INLINE: usize = core::mem::size_of::<Self>();
    const MEMORY: usize = 0;

    fn encode_data(&self, writer: &mut Writer) -> Result<(), DataError> {
        writer.signed_wide(*self);
        Ok(())
    }

    fn decode_data(reader: &mut Reader<'_>) -> Result<Self, DataError> {
        reader.signed_wide()
    }

    fn decode_array<const N: usize>(reader: &mut Reader<'_>) -> Result<[Self; N], DataError> {
        copy_array(reader)
    }
}

impl AktorData for char {
    const INLINE: usize = core::mem::size_of::<Self>();
    const MEMORY: usize = 0;

    fn encode_data(&self, writer: &mut Writer) -> Result<(), DataError> {
        writer.unsigned(u64::from(*self));
        Ok(())
    }

    fn decode_data(reader: &mut Reader<'_>) -> Result<Self, DataError> {
        let value = reader.unsigned()?;
        u32::try_from(value)
            .ok()
            .and_then(char::from_u32)
            .ok_or_else(|| DataError::from(super::DataReason::Character(value)))
    }

    fn decode_array<const N: usize>(reader: &mut Reader<'_>) -> Result<[Self; N], DataError> {
        copy_array(reader)
    }
}

impl AktorData for bool {
    #[inline]
    fn slice_capacity(count: usize) -> usize {
        let size = if count == 0 { 0 } else { count / 8 + 1 };
        size + columns::length(size as u64)
    }

    const ROW: Layout = Layout::BITS;

    #[inline]
    fn survey_row(&self, survey: &mut Survey<'_>) {
        survey.bits(1);
    }

    #[inline]
    fn encode_row<const COLUMNS: bool>(
        &self,
        writer: &mut Writer,
        pack: &mut Pack<'_>,
    ) -> Result<(), DataError> {
        pack.bits(writer, u64::from(*self), 1);
        Ok(())
    }

    #[inline]
    fn decode_row<const COLUMNS: bool>(
        _: &mut Reader<'_>,
        unpack: &mut Unpack<'_>,
    ) -> Result<Self, DataError> {
        Ok(unpack.bits(1)? != 0)
    }

    const INLINE: usize = core::mem::size_of::<Self>();
    const MEMORY: usize = 0;

    #[inline]
    fn encode_data(&self, writer: &mut Writer) -> Result<(), DataError> {
        writer.bytes.push(u8::from(*self));
        Ok(())
    }

    #[inline]
    fn decode_data(reader: &mut Reader<'_>) -> Result<Self, DataError> {
        match reader.byte()? {
            0 => Ok(false),
            1 => Ok(true),
            byte => Err(DataReason::Boolean(byte).into()),
        }
    }

    fn encode_slice(values: &[Self], writer: &mut Writer) -> Result<(), DataError> {
        bits::encode_slice(values, writer);
        Ok(())
    }

    fn decode_vec(reader: &mut Reader<'_>, max: usize) -> Result<Vec<Self>, DataError> {
        bits::decode_vec(reader, max)
    }

    fn encode_array<const N: usize>(
        values: &[Self; N],
        writer: &mut Writer,
    ) -> Result<(), DataError> {
        bits::encode_array(values, writer);
        Ok(())
    }

    fn decode_array<const N: usize>(reader: &mut Reader<'_>) -> Result<[Self; N], DataError> {
        bits::decode_array(reader)
    }
}

impl AktorData for u8 {
    #[inline]
    fn slice_capacity(count: usize) -> usize {
        count + columns::length(count as u64)
    }

    integer_column!(u64, 1);
    const INLINE: usize = core::mem::size_of::<Self>();
    const MEMORY: usize = 0;

    #[inline]
    fn encode_data(&self, writer: &mut Writer) -> Result<(), DataError> {
        writer.bytes.push(*self);
        Ok(())
    }

    #[inline]
    fn decode_data(reader: &mut Reader<'_>) -> Result<Self, DataError> {
        reader.byte()
    }

    fn encode_slice(values: &[Self], writer: &mut Writer) -> Result<(), DataError> {
        writer.slice(values);
        Ok(())
    }

    fn decode_vec(reader: &mut Reader<'_>, max: usize) -> Result<Vec<Self>, DataError> {
        let bytes = reader.slice()?;
        super::within(bytes.len(), max, "values")?;

        Ok(bytes.to_vec())
    }

    fn encode_array<const N: usize>(
        values: &[Self; N],
        writer: &mut Writer,
    ) -> Result<(), DataError> {
        writer.bytes.extend_from_slice(values);
        Ok(())
    }

    fn decode_array<const N: usize>(reader: &mut Reader<'_>) -> Result<[Self; N], DataError> {
        reader.array()
    }
}

impl AktorData for i8 {
    #[inline]
    fn slice_capacity(count: usize) -> usize {
        count + columns::length(count as u64)
    }

    integer_column!(i64, 1);
    const INLINE: usize = core::mem::size_of::<Self>();
    const MEMORY: usize = 0;

    fn encode_data(&self, writer: &mut Writer) -> Result<(), DataError> {
        writer.bytes.push(*self as u8);
        Ok(())
    }

    fn decode_data(reader: &mut Reader<'_>) -> Result<Self, DataError> {
        Ok(reader.byte()? as i8)
    }

    fn encode_slice(values: &[Self], writer: &mut Writer) -> Result<(), DataError> {
        fixed::encode_slice(values, writer, |value| value.to_le_bytes());
        Ok(())
    }

    fn decode_vec(reader: &mut Reader<'_>, max: usize) -> Result<Vec<Self>, DataError> {
        let bytes = reader.slice()?;
        super::within(bytes.len(), max, "values")?;

        Ok(bytes.iter().map(|&byte| byte as i8).collect())
    }

    fn encode_array<const N: usize>(
        values: &[Self; N],
        writer: &mut Writer,
    ) -> Result<(), DataError> {
        writer.bytes.extend(values.iter().map(|&value| value as u8));
        Ok(())
    }

    fn decode_array<const N: usize>(reader: &mut Reader<'_>) -> Result<[Self; N], DataError> {
        Ok(reader.array::<N>()?.map(|byte| byte as i8))
    }
}

macro_rules! float {
    ($($ty:ty),* $(,)?) => { $(
        impl AktorData for $ty {
            #[inline]
            fn slice_capacity(count: usize) -> usize {
                let size = count * size_of::<Self>();
                size + columns::length(size as u64)
            }

            const INLINE: usize = core::mem::size_of::<Self>();
            const MEMORY: usize = 0;

            #[inline]
            fn survey_row(&self, survey: &mut Survey<'_>) {
                survey.bytes(size_of::<Self>());
            }

            #[inline]
            fn encode_data(&self, writer: &mut Writer) -> Result<(), DataError> {
                writer.bytes.extend_from_slice(&self.to_le_bytes());
                Ok(())
            }

            #[inline]
            fn decode_data(reader: &mut Reader<'_>) -> Result<Self, DataError> {
                Ok(Self::from_le_bytes(reader.array()?))
            }

            fn encode_slice(values: &[Self], writer: &mut Writer) -> Result<(), DataError> {
                fixed::encode_slice(values, writer, |value| value.to_le_bytes());
                Ok(())
            }

            fn decode_vec(reader: &mut Reader<'_>, max: usize) -> Result<Vec<Self>, DataError> {
                fixed::decode_vec(reader, max, Self::from_le_bytes)
            }

            fn encode_array<const N: usize>(values: &[Self; N], writer: &mut Writer) -> Result<(), DataError> {
                fixed::encode_array(values, writer)
            }

            fn decode_array<const N: usize>(reader: &mut Reader<'_>) -> Result<[Self; N], DataError> {
                fixed::decode_array(reader)
            }
        }
    )* };
}
float!(f32, f64);

macro_rules! ip_address {
    ($ty:ty, $len:literal) => {
        impl AktorData for $ty {
            const INLINE: usize = $len;
            const MEMORY: usize = 0;

            fn encode_data(&self, writer: &mut Writer) -> Result<(), DataError> {
                writer.bytes.extend_from_slice(&self.octets());
                Ok(())
            }

            fn decode_data(reader: &mut Reader<'_>) -> Result<Self, DataError> {
                Ok(Self::from(reader.array::<$len>()?))
            }
        }
    };
}
ip_address!(Ipv4Addr, 4);
ip_address!(Ipv6Addr, 16);

impl AktorData for IpAddr {
    const INLINE: usize = size_of::<Self>();
    const MEMORY: usize = 0;

    fn encode_data(&self, writer: &mut Writer) -> Result<(), DataError> {
        match self {
            Self::V4(ip) => {
                writer.bytes.push(0);
                ip.encode_data(writer)
            }
            Self::V6(ip) => {
                writer.bytes.push(1);
                ip.encode_data(writer)
            }
        }
    }

    fn decode_data(reader: &mut Reader<'_>) -> Result<Self, DataError> {
        match reader.byte()? {
            0 => Ipv4Addr::decode_data(reader).map(Self::V4),
            1 => Ipv6Addr::decode_data(reader).map(Self::V6),
            tag => Err(DataError::variant::<Self>(tag.into())),
        }
    }
}

#[cfg(feature = "uuid")]
impl AktorData for Uuid {
    const INLINE: usize = 16;
    const MEMORY: usize = 0;

    fn encode_data(&self, writer: &mut Writer) -> Result<(), DataError> {
        writer.bytes.extend_from_slice(self.as_bytes());
        Ok(())
    }

    fn decode_data(reader: &mut Reader<'_>) -> Result<Self, DataError> {
        Ok(Self::from_bytes(reader.array()?))
    }
}

impl AktorData for String {
    #[inline]
    fn initial_capacity(&self) -> usize {
        self.len() + columns::length(self.len() as u64)
    }

    const ROW: Layout = Layout::NUMBER;

    #[inline]
    fn survey_row(&self, survey: &mut Survey<'_>) {
        survey.bytes(self.len());
        self.len().survey_row(survey);
    }

    #[inline]
    fn encode_row<const COLUMNS: bool>(
        &self,
        writer: &mut Writer,
        pack: &mut Pack<'_>,
    ) -> Result<(), DataError> {
        self.len().encode_row::<true>(writer, pack)?;
        writer.bytes.extend_from_slice(self.as_bytes());
        Ok(())
    }

    #[inline]
    fn decode_row<const COLUMNS: bool>(
        reader: &mut Reader<'_>,
        unpack: &mut Unpack<'_>,
    ) -> Result<Self, DataError> {
        Self::decode_max_row(reader, unpack, usize::MAX)
    }

    const INLINE: usize = 24;
    const MEMORY: usize = 0;

    #[inline]
    fn encode_data(&self, writer: &mut Writer) -> Result<(), DataError> {
        writer.slice(self.as_bytes());
        Ok(())
    }

    #[inline]
    fn decode_data(reader: &mut Reader<'_>) -> Result<Self, DataError> {
        decode_str(reader).map(String::from)
    }
}

#[inline]
fn decode_str<'a>(reader: &mut Reader<'a>) -> Result<&'a str, DataError> {
    decode_str_max(reader, usize::MAX)
}

#[inline]
fn decode_str_max<'a>(reader: &mut Reader<'a>, max: usize) -> Result<&'a str, DataError> {
    let bytes = reader.slice()?;
    super::within(bytes.len(), max, "bytes")?;

    Ok(core::str::from_utf8(bytes)?)
}

impl Sealed for String {}
impl Sealed for Box<str> {}
impl Sealed for Cow<'_, str> {}
impl<T> Sealed for Vec<T> {}
impl<T> Sealed for Box<[T]> {}
impl<T: Clone> Sealed for Cow<'_, [T]> {}

impl AktorMaxLen for String {
    #[inline]
    fn decode_max_row(
        reader: &mut Reader<'_>,
        unpack: &mut Unpack<'_>,
        max: usize,
    ) -> Result<Self, DataError> {
        let length = usize::decode_row::<true>(reader, unpack)?;
        super::within(length, max, "bytes")?;

        Ok(String::from(core::str::from_utf8(reader.take(length)?)?))
    }

    fn decode_max(reader: &mut Reader<'_>, max: usize) -> Result<Self, DataError> {
        decode_str_max(reader, max).map(String::from)
    }

    const UNIT: &'static str = "bytes";

    fn max_len_count(&self) -> usize {
        self.len()
    }
}

impl AktorMaxLen for Box<str> {
    fn decode_max(reader: &mut Reader<'_>, max: usize) -> Result<Self, DataError> {
        decode_str_max(reader, max).map(Box::from)
    }

    const UNIT: &'static str = "bytes";

    fn max_len_count(&self) -> usize {
        self.len()
    }
}

impl AktorMaxLen for Cow<'_, str> {
    fn decode_max(reader: &mut Reader<'_>, max: usize) -> Result<Self, DataError> {
        decode_str_max(reader, max).map(|text| Cow::Owned(text.into()))
    }

    const UNIT: &'static str = "bytes";

    fn max_len_count(&self) -> usize {
        self.len()
    }
}

impl<T: AktorData> AktorMaxLen for Vec<T> {
    fn decode_max(reader: &mut Reader<'_>, max: usize) -> Result<Self, DataError> {
        T::decode_vec(reader, max)
    }

    fn max_len_count(&self) -> usize {
        self.len()
    }
}

impl<T: AktorData> AktorMaxLen for Box<[T]> {
    fn decode_max(reader: &mut Reader<'_>, max: usize) -> Result<Self, DataError> {
        T::decode_vec(reader, max).map(Vec::into_boxed_slice)
    }

    fn max_len_count(&self) -> usize {
        self.len()
    }
}

impl<T: Clone + AktorData> AktorMaxLen for Cow<'_, [T]> {
    fn decode_max(reader: &mut Reader<'_>, max: usize) -> Result<Self, DataError> {
        T::decode_vec(reader, max).map(Cow::Owned)
    }

    fn max_len_count(&self) -> usize {
        self.len()
    }
}

impl AktorData for Box<str> {
    const INLINE: usize = 16;
    const MEMORY: usize = 0;

    fn encode_data(&self, writer: &mut Writer) -> Result<(), DataError> {
        writer.slice(self.as_bytes());
        Ok(())
    }

    fn decode_data(reader: &mut Reader<'_>) -> Result<Self, DataError> {
        decode_str(reader).map(Box::from)
    }

    fn decode_vec(reader: &mut Reader<'_>, max: usize) -> Result<Vec<Self>, DataError> {
        decode_leaves(reader, max)
    }
}

impl AktorData for Cow<'_, str> {
    const INLINE: usize = 24;
    const MEMORY: usize = 0;

    fn encode_data(&self, writer: &mut Writer) -> Result<(), DataError> {
        writer.slice(self.as_bytes());
        Ok(())
    }

    fn decode_data(reader: &mut Reader<'_>) -> Result<Self, DataError> {
        decode_str(reader).map(|text| Cow::Owned(text.into()))
    }

    fn decode_vec(reader: &mut Reader<'_>, max: usize) -> Result<Vec<Self>, DataError> {
        decode_leaves(reader, max)
    }
}

impl<T: AktorData + Clone> AktorData for Cow<'_, [T]> {
    const INLINE: usize = 24;
    const MEMORY: usize = 0;

    fn wire_shape(shape: &mut WireShape) {
        shape.ty::<T>();
    }

    fn encode_data(&self, writer: &mut Writer) -> Result<(), DataError> {
        T::encode_slice(self, writer)
    }

    fn decode_data(reader: &mut Reader<'_>) -> Result<Self, DataError> {
        T::decode_vec(reader, usize::MAX).map(Cow::Owned)
    }
}

impl<T: AktorData> AktorData for Vec<T> {
    #[inline]
    fn survey_row(&self, survey: &mut Survey<'_>) {
        survey.bytes(columns::length(self.len() as u64));
    }

    #[inline]
    fn initial_capacity(&self) -> usize {
        T::slice_capacity(self.len())
    }

    const INLINE: usize = 24;
    const MEMORY: usize = 0;

    fn wire_shape(shape: &mut WireShape) {
        shape.ty::<T>();
    }

    #[inline]
    fn encode_data(&self, writer: &mut Writer) -> Result<(), DataError> {
        T::encode_slice(self, writer)
    }

    #[inline]
    fn decode_data(reader: &mut Reader<'_>) -> Result<Self, DataError> {
        T::decode_vec(reader, usize::MAX)
    }
}

impl<T: AktorData> AktorData for Box<[T]> {
    const INLINE: usize = 16;
    const MEMORY: usize = 0;

    fn wire_shape(shape: &mut WireShape) {
        shape.ty::<T>();
    }

    fn encode_data(&self, writer: &mut Writer) -> Result<(), DataError> {
        T::encode_slice(self, writer)
    }

    fn decode_data(reader: &mut Reader<'_>) -> Result<Self, DataError> {
        T::decode_vec(reader, usize::MAX).map(Vec::into_boxed_slice)
    }
}

// Each decoded Arc gets its own counts. Allow for padding before the data
// and up to seven more bytes at the end for pointer alignment.
const fn arc_overhead<T>() -> usize {
    super::align_size(2 * 8, align_of::<T>()) + 7
}

impl<T: AktorData> AktorData for Arc<T> {
    const INLINE: usize = 8;
    const MEMORY: usize = Self::INLINE + arc_overhead::<T>();

    fn wire_shape(shape: &mut WireShape) {
        shape.ty::<T>();
    }

    fn encode_data(&self, writer: &mut Writer) -> Result<(), DataError> {
        writer.charge(T::INLINE.max(T::MEMORY));
        self.as_ref().encode_data(writer)
    }

    fn decode_data(reader: &mut Reader<'_>) -> Result<Self, DataError> {
        reader.charge_elements::<T>(1)?;
        T::decode_data(reader).map(Arc::new)
    }
}

impl AktorData for Arc<str> {
    const INLINE: usize = 16;
    const MEMORY: usize = Self::INLINE + arc_overhead::<u8>();

    fn encode_data(&self, writer: &mut Writer) -> Result<(), DataError> {
        writer.slice(self.as_bytes());
        Ok(())
    }

    fn decode_data(reader: &mut Reader<'_>) -> Result<Self, DataError> {
        Self::decode_max(reader, usize::MAX)
    }
}
impl Sealed for Arc<str> {}
impl AktorMaxLen for Arc<str> {
    const UNIT: &'static str = "bytes";

    fn decode_max(reader: &mut Reader<'_>, max: usize) -> Result<Self, DataError> {
        decode_str_max(reader, max).map(Arc::from)
    }

    fn max_len_count(&self) -> usize {
        self.len()
    }
}

impl<T: AktorData> AktorData for Arc<[T]> {
    const INLINE: usize = 16;
    const MEMORY: usize = Self::INLINE + arc_overhead::<T>();

    fn wire_shape(shape: &mut WireShape) {
        shape.ty::<T>();
    }

    fn encode_data(&self, writer: &mut Writer) -> Result<(), DataError> {
        writer.charge(T::INLINE.saturating_mul(self.len()));
        T::encode_slice(self, writer)
    }

    fn decode_data(reader: &mut Reader<'_>) -> Result<Self, DataError> {
        Self::decode_max(reader, usize::MAX)
    }
}
impl<T> Sealed for Arc<[T]> {}
impl<T: AktorData> AktorMaxLen for Arc<[T]> {
    fn decode_max(reader: &mut Reader<'_>, max: usize) -> Result<Self, DataError> {
        let values = T::decode_vec(reader, max)?;

        // The Vec stays alive while Arc copies the elements into its own allocation.
        reader.charge(size_of_val(values.as_slice()))?;
        Ok(Arc::from(values))
    }

    fn max_len_count(&self) -> usize {
        self.len()
    }
}

#[cfg(feature = "arrayvec")]
impl<T: AktorData, const N: usize> AktorData for ArrayVec<T, N> {
    const INLINE: usize = super::aggregate_size::<Self>(&[&[4, T::INLINE.saturating_mul(N)]]);

    fn wire_shape(shape: &mut WireShape) {
        shape.ty::<T>();
    }

    fn encode_data(&self, writer: &mut Writer) -> Result<(), DataError> {
        T::encode_slice(self, writer)
    }

    fn decode_data(reader: &mut Reader<'_>) -> Result<Self, DataError> {
        Self::decode_max(reader, N)
    }
}
#[cfg(feature = "arrayvec")]
impl<T, const N: usize> Sealed for ArrayVec<T, N> {}
#[cfg(feature = "arrayvec")]
impl<T: AktorData, const N: usize> AktorMaxLen for ArrayVec<T, N> {
    fn decode_max(reader: &mut Reader<'_>, max: usize) -> Result<Self, DataError> {
        let max = N.min(max);
        let values = T::decode_vec(reader, max)?;

        // A handwritten decode_vec can ignore max, and ArrayVec panics on overflow.
        super::within(values.len(), max, "values")?;
        Ok(values.into_iter().collect())
    }

    fn max_len_count(&self) -> usize {
        self.len()
    }
}

#[cfg(feature = "arrayvec")]
impl<const N: usize> AktorData for ArrayString<N> {
    const INLINE: usize = size_of::<Self>();

    fn encode_data(&self, writer: &mut Writer) -> Result<(), DataError> {
        writer.slice(self.as_bytes());
        Ok(())
    }

    fn decode_data(reader: &mut Reader<'_>) -> Result<Self, DataError> {
        Self::decode_max(reader, N)
    }
}
#[cfg(feature = "arrayvec")]
impl<const N: usize> Sealed for ArrayString<N> {}
#[cfg(feature = "arrayvec")]
impl<const N: usize> AktorMaxLen for ArrayString<N> {
    const UNIT: &'static str = "bytes";

    fn decode_max(reader: &mut Reader<'_>, max: usize) -> Result<Self, DataError> {
        let text = decode_str_max(reader, max.min(N))?;

        match Self::from(text) {
            Ok(value) => Ok(value),
            Err(_) => Err(DataReason::ArrayLength.into()),
        }
    }

    fn max_len_count(&self) -> usize {
        self.len()
    }
}

impl<T: AktorData> AktorData for Option<T> {
    const ROW: Layout = Layout::fields(&[Layout::BITS, T::ROW]);

    #[inline]
    fn survey_row(&self, survey: &mut Survey<'_>) {
        survey.bits(1);
        match self {
            Some(value) => value.survey_row(survey),
            None => survey.index += T::ROW.numbers,
        }
    }

    #[inline]
    fn encode_row<const COLUMNS: bool>(
        &self,
        writer: &mut Writer,
        pack: &mut Pack<'_>,
    ) -> Result<(), DataError> {
        pack.bits(writer, u64::from(self.is_some()), 1);
        match self {
            Some(value) => writer.write_field::<_, true>(value, pack),
            None => {
                pack.index += T::ROW.numbers;
                Ok(())
            }
        }
    }

    #[inline]
    fn decode_row<const COLUMNS: bool>(
        reader: &mut Reader<'_>,
        unpack: &mut Unpack<'_>,
    ) -> Result<Self, DataError> {
        if unpack.bits(1)? != 0 {
            return reader.read_field::<_, true>(unpack).map(Some);
        }

        unpack.index += T::ROW.numbers;
        Ok(None)
    }

    const INLINE: usize = super::aggregate_size::<Self>(&[&[], &[T::INLINE]]);

    fn wire_shape(shape: &mut WireShape) {
        shape.ty::<T>();
    }

    #[inline]
    fn encode_data(&self, writer: &mut Writer) -> Result<(), DataError> {
        match self {
            Some(value) => {
                writer.bytes.push(1);
                writer.write(value)
            }
            None => {
                writer.bytes.push(0);
                Ok(())
            }
        }
    }

    #[inline]
    fn decode_data(reader: &mut Reader<'_>) -> Result<Self, DataError> {
        match reader.byte()? {
            0 => Ok(None),
            1 => reader.read().map(Some),
            value => Err(DataError::from(super::DataReason::OptionTag(value))),
        }
    }
}

impl<T: AktorData, E: AktorData> AktorData for Result<T, E> {
    const INLINE: usize = super::aggregate_size::<Self>(&[&[T::INLINE], &[E::INLINE]]);

    fn wire_shape(shape: &mut WireShape) {
        shape.ty::<T>();
        shape.ty::<E>();
    }

    fn encode_data(&self, writer: &mut Writer) -> Result<(), DataError> {
        match self {
            Ok(value) => {
                writer.bytes.push(0);
                writer.write(value)
            }
            Err(error) => {
                writer.bytes.push(1);
                writer.write(error)
            }
        }
    }

    fn decode_data(reader: &mut Reader<'_>) -> Result<Self, DataError> {
        match reader.byte()? {
            0 => reader.read().map(Ok),
            1 => reader.read().map(Err),
            value => Err(DataError::from(super::DataReason::ResultTag(value))),
        }
    }
}

impl<T: AktorData> AktorData for Box<T> {
    const INLINE: usize = 8;

    fn wire_shape(shape: &mut WireShape) {
        shape.ty::<T>();
    }

    fn encode_data(&self, writer: &mut Writer) -> Result<(), DataError> {
        writer.charge(T::INLINE.max(T::MEMORY));
        self.as_ref().encode_data(writer)
    }

    fn decode_data(reader: &mut Reader<'_>) -> Result<Self, DataError> {
        reader.charge_elements::<T>(1)?;
        T::decode_data(reader).map(Box::new)
    }
}

impl<T: AktorData, const N: usize> AktorData for [T; N] {
    const INLINE: usize = T::INLINE.saturating_mul(N);

    fn wire_shape(shape: &mut WireShape) {
        shape.ty::<T>();
    }

    fn encode_data(&self, writer: &mut Writer) -> Result<(), DataError> {
        T::encode_array(self, writer)
    }

    fn decode_data(reader: &mut Reader<'_>) -> Result<Self, DataError> {
        T::decode_array(reader)
    }
}

macro_rules! tuple {
    ($(($($ty:ident:$index:tt),+)),* $(,)?) => { $(
        impl<$($ty: AktorData),+> AktorData for ($($ty,)+) {
            const INLINE: usize = super::aggregate_size::<Self>(&[&[$($ty::INLINE),+]]);

            fn wire_shape(shape: &mut WireShape) {
                $(shape.ty::<$ty>();)+
            }

            fn encode_data(&self, writer: &mut Writer) -> Result<(), DataError> {
                $(writer.write(&self.$index)?;)+
                Ok(())
            }

            fn decode_data(reader: &mut Reader<'_>) -> Result<Self, DataError> {
                Ok(($(reader.read::<$ty>()?,)+))
            }
        }
    )* };
}
tuple!(
    (A:0),
    (A:0,B:1),
    (A:0,B:1,C:2),
    (A:0,B:1,C:2,D:3),
    (A:0,B:1,C:2,D:3,E:4),
    (A:0,B:1,C:2,D:3,E:4,F:5),
    (A:0,B:1,C:2,D:3,E:4,F:5,G:6),
    (A:0,B:1,C:2,D:3,E:4,F:5,G:6,H:7),
    (A:0,B:1,C:2,D:3,E:4,F:5,G:6,H:7,I:8),
    (A:0,B:1,C:2,D:3,E:4,F:5,G:6,H:7,I:8,J:9),
    (A:0,B:1,C:2,D:3,E:4,F:5,G:6,H:7,I:8,J:9,K:10),
    (A:0,B:1,C:2,D:3,E:4,F:5,G:6,H:7,I:8,J:9,K:10,L:11)
);

impl<T: AktorData> AktorData for VecDeque<T> {
    const INLINE: usize = 32;
    const MEMORY: usize = 0;

    fn wire_shape(shape: &mut WireShape) {
        shape.ty::<T>();
    }

    fn encode_data(&self, writer: &mut Writer) -> Result<(), DataError> {
        writer.length(self.len());
        let (first, second) = self.as_slices();

        writer.write_elements(first, |writer, value| value.encode_data(writer))?;
        writer.write_elements(second, |writer, value| value.encode_data(writer))
    }

    fn decode_data(reader: &mut Reader<'_>) -> Result<Self, DataError> {
        let count = reader.length()?;

        // Two slices can't share columns, so a VecDeque always stays in rows.
        reader
            .read_elements(count, T::decode_data)
            .map(VecDeque::from)
    }
}

// A node has eleven slots and can be just under half full.
fn tree_slots(count: usize) -> usize {
    match count {
        0 => 0,
        _ => count.saturating_mul(3).max(11),
    }
}

// std keeps an eighth of the table free and rounds up to a power of two, with at least four.
#[cfg(feature = "std")]
fn hash_slots(count: usize) -> usize {
    match count {
        0 => 0,
        _ => count
            .saturating_mul(8)
            .div_ceil(7)
            .checked_next_power_of_two()
            .unwrap_or(usize::MAX)
            .max(4),
    }
}

// The 16 pays for the edges in a BTree and the control bytes in a HashMap.
fn table_memory<T>(slots: usize, slot: usize) -> usize {
    slots.saturating_mul(slot.max(align_of::<T>()).saturating_add(16))
}

impl<T: AktorData + Ord> AktorData for BTreeSet<T> {
    const INLINE: usize = 24;
    const MEMORY: usize = 0;

    fn wire_shape(shape: &mut WireShape) {
        shape.ty::<T>();
    }

    fn encode_data(&self, writer: &mut Writer) -> Result<(), DataError> {
        writer.charge(table_memory::<T>(tree_slots(self.len()), T::INLINE));
        writer.length(self.len());
        self.iter().try_for_each(|value| writer.write_slot(value))
    }

    fn decode_data(reader: &mut Reader<'_>) -> Result<Self, DataError> {
        let count = reader.length()?;
        reader.charge(table_memory::<T>(tree_slots(count), size_of::<T>()))?;
        let mut values = BTreeSet::new();

        for _ in 0..count {
            values.insert(reader.read_slot()?);
        }

        Ok(values)
    }
}

impl<K: AktorData + Ord, V: AktorData> AktorData for BTreeMap<K, V> {
    const INLINE: usize = 24;
    const MEMORY: usize = 0;

    fn wire_shape(shape: &mut WireShape) {
        shape.ty::<K>();
        shape.ty::<V>();
    }

    fn encode_data(&self, writer: &mut Writer) -> Result<(), DataError> {
        writer.charge(table_memory::<(K, V)>(
            tree_slots(self.len()),
            <(K, V)>::INLINE,
        ));
        writer.length(self.len());

        for (key, value) in self {
            writer.write_slot(key)?;
            writer.write_slot(value)?;
        }

        Ok(())
    }

    fn decode_data(reader: &mut Reader<'_>) -> Result<Self, DataError> {
        let count = reader.length()?;
        reader.charge(table_memory::<(K, V)>(
            tree_slots(count),
            size_of::<(K, V)>(),
        ))?;
        let mut values = BTreeMap::new();

        for _ in 0..count {
            values.insert(reader.read_slot()?, reader.read_slot()?);
        }

        Ok(values)
    }
}

#[cfg(feature = "std")]
impl<K, V, H> AktorData for HashMap<K, V, H>
where
    K: AktorData + Eq + Hash,
    V: AktorData,
    H: BuildHasher + Default,
{
    const INLINE: usize = 32usize.saturating_add(super::opaque_size::<H>());
    const MEMORY: usize = 0;

    fn wire_shape(shape: &mut WireShape) {
        shape.ty::<K>();
        shape.ty::<V>();
    }

    fn encode_data(&self, writer: &mut Writer) -> Result<(), DataError> {
        writer.charge(table_memory::<(K, V)>(
            hash_slots(self.len()),
            <(K, V)>::INLINE,
        ));
        writer.length(self.len());

        for (key, value) in self {
            writer.write_slot(key)?;
            writer.write_slot(value)?;
        }

        Ok(())
    }

    fn decode_data(reader: &mut Reader<'_>) -> Result<Self, DataError> {
        let count = reader.length()?;
        reader.charge(table_memory::<(K, V)>(
            hash_slots(count),
            size_of::<(K, V)>(),
        ))?;
        let mut values = HashMap::with_hasher(H::default());
        if let Err(error) = values.try_reserve(count) {
            return Err(DataReason::Allocation { count, error }.into());
        }

        for _ in 0..count {
            values.insert(reader.read_slot()?, reader.read_slot()?);
        }

        Ok(values)
    }
}

#[cfg(feature = "std")]
impl<T, H> AktorData for HashSet<T, H>
where
    T: AktorData + Eq + Hash,
    H: BuildHasher + Default,
{
    const INLINE: usize = 32usize.saturating_add(super::opaque_size::<H>());
    const MEMORY: usize = 0;

    fn wire_shape(shape: &mut WireShape) {
        shape.ty::<T>();
    }

    fn encode_data(&self, writer: &mut Writer) -> Result<(), DataError> {
        writer.charge(table_memory::<T>(hash_slots(self.len()), T::INLINE));
        writer.length(self.len());
        self.iter().try_for_each(|value| writer.write_slot(value))
    }

    fn decode_data(reader: &mut Reader<'_>) -> Result<Self, DataError> {
        let count = reader.length()?;
        reader.charge(table_memory::<T>(hash_slots(count), size_of::<T>()))?;
        let mut values = HashSet::with_hasher(H::default());
        if let Err(error) = values.try_reserve(count) {
            return Err(DataReason::Allocation { count, error }.into());
        }

        for _ in 0..count {
            values.insert(reader.read_slot()?);
        }

        Ok(values)
    }
}
