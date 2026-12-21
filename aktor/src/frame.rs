use alloc::{borrow::Cow, vec::Vec};
use core::{cell::Cell, ops::Deref};
use pakke::{Pak, PakError, Reader, Writer};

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

impl Pak for Payload<'_> {
    const INLINE: usize = Vec::<u8>::INLINE;
    const MEMORY: usize = Vec::<u8>::MEMORY;

    fn encode_data(&self, writer: &mut Writer) -> Result<(), PakError> {
        writer.slice(self);
        Ok(())
    }

    fn decode_data(reader: &mut Reader<'_>) -> Result<Self, PakError> {
        Ok(reader.slice()?.to_vec().into())
    }
}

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

    pub fn own(&self, mut frame: Vec<u8>) -> Result<Payload<'static>, PakError> {
        let start = self.start();
        let end = start
            .checked_add(self.len)
            .filter(|end| *end <= frame.len())
            .ok_or_else(|| PakError::new("truncated payload"))?;
        frame.truncate(end);

        Ok(Payload {
            bytes: Cow::Owned(frame),
            start,
        })
    }
}
impl Pak for PayloadRange {
    const INLINE: usize = Vec::<u8>::INLINE;
    const MEMORY: usize = Vec::<u8>::MEMORY;

    fn encode_data(&self, writer: &mut Writer) -> Result<(), PakError> {
        writer.length(self.len);
        self.start.set(writer.position());
        Ok(())
    }

    fn decode_data(reader: &mut Reader<'_>) -> Result<Self, PakError> {
        let len = reader.slice()?.len();
        let start = reader.position() - len;
        Ok(Self {
            start: Cell::new(start),
            len,
        })
    }
}
