use super::types::{DataReason, Values};
use super::{
    AktorData, AktorMaxLen, DataError, Reader, Writer, bits, charge, fixed, sealed::Sealed,
};
use alloc::{
    borrow::Cow,
    boxed::Box,
    collections::{BTreeMap, BTreeSet, VecDeque},
    string::String,
    vec::Vec,
};
use core::any::type_name;
#[cfg(feature = "std")]
use core::hash::{BuildHasher, Hash};
#[cfg(feature = "transport")]
use er::*;
#[cfg(feature = "std")]
use std::collections::{HashMap, HashSet};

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
        // Bytes already consumed can only raise the limit. Recount at the boundary.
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

pub struct WireShape {
    pub hash: u64,
    active: Vec<&'static str>,
}
impl Default for WireShape {
    fn default() -> Self {
        Self {
            hash: 0xcbf29ce484222325,
            active: Vec::new(),
        }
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

    pub fn reason(&self) -> &DataReason {
        let mut reason = self.reason.as_ref();
        while let DataReason::Field { error, .. } = reason {
            reason = &error.reason;
        }
        reason
    }

    pub fn into_parts(mut self) -> (Self, String) {
        let mut reason = self.reason.as_mut();
        let report = loop {
            match reason {
                DataReason::Field { error, .. } | DataReason::MemoryDuringDecode { error, .. } => {
                    reason = &mut error.reason
                }
                DataReason::External { report, .. } => break report.take().unwrap_or_default(),
                _ => break String::new(),
            }
        };
        (self, report)
    }

    #[cfg(feature = "transport")]
    #[track_caller]
    pub(super) fn reported(self) -> (Self, String) {
        let tree = crate::report::codec_error(self);
        let text = tree.er_report();
        (tree.top, text)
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
    writer.length(values.len());
    values.iter().try_for_each(|value| writer.write(value))
}

// Don't preallocate from `count`, growing as elements arrive keeps the memory budget honest.
pub fn decode_vec<T: AktorData>(reader: &mut Reader<'_>, max: usize) -> Result<Vec<T>, DataError> {
    let count = reader.length()?;
    super::within(count, max, "values")?;

    read_elements(reader, count)
}

fn read_elements<T: AktorData>(reader: &mut Reader<'_>, count: usize) -> Result<Vec<T>, DataError> {
    let mut values = Vec::new();

    for _ in 0..count {
        values.push(reader.read()?);
    }

    Ok(values)
}

// Only for builtins with no memory charge or nested reads. A nested decoder
// could spend the same remaining budget while the reservation is still live.
fn decode_leaves<T: AktorData>(reader: &mut Reader<'_>, max: usize) -> Result<Vec<T>, DataError> {
    const { assert!(T::MEMORY == 0 && T::INLINE != 0 && size_of::<T>() != 0) }

    let count = reader.length()?;
    super::within(count, max, "values")?;

    let available = reader.rest.len();
    #[cfg(feature = "transport")]
    let available = available.min(super::LEFT.get());

    if count > available / size_of::<T>()
        || reader.depth >= super::MAX_DEPTH
        || count > reader.values.limit.saturating_sub(reader.values.count)
    {
        return read_elements(reader, count);
    }

    let mut values = Vec::with_capacity(count);

    for _ in 0..count {
        reader.values.count += 1;
        values.push(T::decode_data(reader)?);
    }

    Ok(values)
}

pub fn decode_array<T: AktorData, const N: usize>(
    reader: &mut Reader<'_>,
) -> Result<[T; N], DataError> {
    let mut values = Vec::with_capacity(N);

    for _ in 0..N {
        values.push(reader.read()?);
    }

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

macro_rules! unsigned {
    ($($ty:ty => $size:expr),* $(,)?) => { $(
        impl AktorData for $ty {
            const INLINE: usize = $size;
            const MEMORY: usize = 0;

            #[inline]
            fn encode_data(&self, writer: &mut Writer) -> Result<(), DataError> {
                writer.unsigned(*self as u64);
                Ok(())
            }

            #[inline]
            fn decode_data(reader: &mut Reader<'_>) -> Result<Self, DataError> {
                Ok(Self::try_from(reader.unsigned()?)?)
            }

            fn decode_vec(reader: &mut Reader<'_>, max: usize) -> Result<Vec<Self>, DataError> {
                decode_leaves(reader, max)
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

            #[inline]
            fn encode_data(&self, writer: &mut Writer) -> Result<(), DataError> {
                writer.signed(*self as i64);
                Ok(())
            }

            #[inline]
            fn decode_data(reader: &mut Reader<'_>) -> Result<Self, DataError> {
                Ok(Self::try_from(reader.signed()?)?)
            }

            fn decode_vec(reader: &mut Reader<'_>, max: usize) -> Result<Vec<Self>, DataError> {
                decode_leaves(reader, max)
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
            value => Err(DataError::from(super::DataReason::Boolean(value))),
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
            const INLINE: usize = core::mem::size_of::<Self>();
            const MEMORY: usize = 0;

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

impl AktorData for String {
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

    fn decode_vec(reader: &mut Reader<'_>, max: usize) -> Result<Vec<Self>, DataError> {
        decode_leaves(reader, max)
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

impl<T: AktorData> AktorData for Option<T> {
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

#[cfg(feature = "transport")]
impl<E: AktorData + core::error::Error + 'static> AktorData for ErTree<E> {
    const INLINE: usize = super::aggregate_size::<Self>(&[&[E::INLINE, 8, 24]]);

    fn wire_shape(shape: &mut WireShape) {
        shape.ty::<E>();
    }

    fn encode_data(&self, writer: &mut Writer) -> Result<(), DataError> {
        writer.write(&self.top)?;
        writer.write(&self.er_report())
    }

    fn decode_data(reader: &mut Reader<'_>) -> Result<Self, DataError> {
        let error: E = reader.read()?;
        let report: String = reader.read()?;

        Ok(error.er_save("worker", report))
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
        charge(T::MEMORY);
        self.as_ref().encode_data(writer)
    }

    fn decode_data(reader: &mut Reader<'_>) -> Result<Self, DataError> {
        reader.charge_value::<T>()?;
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
        self.iter().try_for_each(|value| writer.write(value))
    }

    fn decode_data(reader: &mut Reader<'_>) -> Result<Self, DataError> {
        decode_vec(reader, usize::MAX).map(VecDeque::from)
    }
}

impl<T: AktorData + Ord> AktorData for BTreeSet<T> {
    const INLINE: usize = 24;
    const MEMORY: usize = 0;

    fn wire_shape(shape: &mut WireShape) {
        shape.ty::<T>();
    }

    fn encode_data(&self, writer: &mut Writer) -> Result<(), DataError> {
        writer.length(self.len());
        self.iter().try_for_each(|value| writer.write(value))
    }

    fn decode_data(reader: &mut Reader<'_>) -> Result<Self, DataError> {
        let count = reader.length()?;
        let mut values = BTreeSet::new();

        for _ in 0..count {
            values.insert(reader.read()?);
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
        writer.length(self.len());

        for (key, value) in self {
            writer.write(key)?;
            writer.write(value)?;
        }

        Ok(())
    }

    fn decode_data(reader: &mut Reader<'_>) -> Result<Self, DataError> {
        let count = reader.length()?;
        let mut values = BTreeMap::new();

        for _ in 0..count {
            values.insert(reader.read()?, reader.read()?);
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
        writer.length(self.len());

        for (key, value) in self {
            writer.write(key)?;
            writer.write(value)?;
        }

        Ok(())
    }

    fn decode_data(reader: &mut Reader<'_>) -> Result<Self, DataError> {
        let count = reader.length()?;
        let mut values = HashMap::with_hasher(H::default());

        for _ in 0..count {
            values.insert(reader.read()?, reader.read()?);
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
        writer.length(self.len());
        self.iter().try_for_each(|value| writer.write(value))
    }

    fn decode_data(reader: &mut Reader<'_>) -> Result<Self, DataError> {
        let count = reader.length()?;
        let mut values = HashSet::with_hasher(H::default());

        for _ in 0..count {
            values.insert(reader.read()?);
        }

        Ok(values)
    }
}
