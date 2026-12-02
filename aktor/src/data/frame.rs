use super::{AktorData, DataError, Reader, Writer};
use alloc::{borrow::Cow, vec::Vec};
use core::{cell::Cell, ops::Deref};

/// An encoded argument or reply, which can still own the frame it arrived in.
#[derive(Clone, Debug, Default)]
pub struct Payload<'a> {
    bytes: Cow<'a, [u8]>,
    start: usize,
}
impl Deref for Payload<'_> {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        &self.bytes[self.start..]
    }
}
impl<'a> From<&'a [u8]> for Payload<'a> {
    fn from(bytes: &'a [u8]) -> Self {
        Self {
            bytes: Cow::Borrowed(bytes),
            start: 0,
        }
    }
}
impl From<Vec<u8>> for Payload<'_> {
    fn from(bytes: Vec<u8>) -> Self {
        Self {
            bytes: Cow::Owned(bytes),
            start: 0,
        }
    }
}

impl AktorData for Payload<'_> {
    const INLINE: usize = Vec::<u8>::INLINE;
    const MEMORY: usize = Vec::<u8>::MEMORY;

    fn encode_data(&self, writer: &mut Writer) -> Result<(), DataError> {
        writer.slice(self);
        Ok(())
    }

    fn decode_data(reader: &mut Reader<'_>) -> Result<Self, DataError> {
        Ok(reader.slice()?.to_vec().into())
    }
}

/// The length in the envelope header and the position of its bytes in the complete frame.
pub struct PayloadRange {
    start: Cell<usize>,
    len: usize,
}
impl PayloadRange {
    #[cfg(all(
        feature = "wasm_browser_worker_server",
        target_family = "wasm",
        target_os = "unknown"
    ))]
    pub(crate) fn for_header(len: usize) -> Self {
        Self {
            start: Cell::new(0),
            len,
        }
    }

    pub(crate) fn start(&self) -> usize {
        self.start.get()
    }

    pub fn own(&self, mut frame: Vec<u8>) -> Result<Payload<'static>, DataError> {
        let start = self.start();
        let end = start
            .checked_add(self.len)
            .filter(|end| *end <= frame.len())
            .ok_or(super::DataReason::Truncated)?;
        frame.truncate(end);

        Ok(Payload {
            bytes: Cow::Owned(frame),
            start,
        })
    }
}
impl AktorData for PayloadRange {
    const INLINE: usize = Vec::<u8>::INLINE;
    const MEMORY: usize = Vec::<u8>::MEMORY;

    fn encode_data(&self, writer: &mut Writer) -> Result<(), DataError> {
        writer.length(self.len);
        self.start.set(writer.bytes.len());
        Ok(())
    }

    fn decode_data(reader: &mut Reader<'_>) -> Result<Self, DataError> {
        let len = reader.slice()?.len();
        let start = reader.total - reader.rest.len() - len;
        Ok(Self {
            start: Cell::new(start),
            len,
        })
    }
}
