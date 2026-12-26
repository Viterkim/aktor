use alloc::{borrow::Cow, vec::Vec};
use core::{cell::Cell, ops::Deref};
use er::*;
#[cfg(aktor_browser_workers)]
use pakke::same_program::Sent;
use pakke::{Encode, Pak, PakError, Reader, Writer};

#[derive(Clone, Default)]
pub struct Payload<'a> {
    bytes: Cow<'a, [u8]>,
    start: usize,
    #[cfg(aktor_browser_workers)]
    secret: bool,
}
#[cfg(aktor_browser_workers)]
impl Payload<'_> {
    pub fn secret(mut self, secret: bool) -> Self {
        self.secret = secret;
        self
    }

    pub fn is_secret(&self) -> bool {
        self.secret
    }
}
#[cfg(aktor_browser_workers)]
impl Drop for Payload<'_> {
    fn drop(&mut self) {
        if self.secret
            && let Cow::Owned(bytes) = &mut self.bytes
        {
            bytes.fill(0);
            // Nobody reads the bytes after this, so rustc would leave the `fill` out.
            core::hint::black_box(bytes);
        }
    }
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
            ..Self::default()
        }
    }
}
#[cfg(aktor_browser_workers)]
impl From<Sent> for Payload<'_> {
    fn from(sent: Sent) -> Self {
        Self::from(sent.bytes).secret(sent.secret)
    }
}
impl From<Vec<u8>> for Payload<'_> {
    fn from(bytes: Vec<u8>) -> Self {
        Self {
            bytes: Cow::Owned(bytes),
            ..Self::default()
        }
    }
}

impl Encode for Payload<'_> {
    const INLINE: usize = Vec::<u8>::INLINE;
    const MEMORY: usize = Vec::<u8>::MEMORY;

    fn encode_data(&self, writer: &mut Writer) -> Result<(), PakError> {
        writer.slice(self);
        Ok(())
    }
}
impl Pak for Payload<'_> {
    fn decode_data(reader: &mut Reader<'_>) -> Result<Self, PakError> {
        Ok(reader.slice()?.to_vec().into())
    }
}

#[derive(Debug)]
pub struct PayloadRange {
    start: Cell<usize>,
    len: usize,
}
impl PayloadRange {
    #[cfg(aktor_browser_workers)]
    pub(crate) fn for_header(len: usize) -> Self {
        Self {
            start: Cell::new(0),
            len,
        }
    }

    pub(crate) fn start(&self) -> usize {
        self.start.get()
    }
}

#[derive(Er)]
struct PayloadRangeErr {
    start: usize,
    len: usize,
    frame: usize,
}
impl PayloadRange {
    pub fn own(&self, mut frame: Vec<u8>) -> Result<Payload<'static>, PakError> {
        let start = self.start();
        let end = start
            .checked_add(self.len)
            .filter(|end| *end <= frame.len())
            .ok_or_else(|| PakError::new(PayloadRangeErr::new(start, self.len, frame.len())))?;
        frame.truncate(end);

        let mut payload = Payload::from(frame);
        payload.start = start;
        Ok(payload)
    }
}
impl Encode for PayloadRange {
    const INLINE: usize = Vec::<u8>::INLINE;
    const MEMORY: usize = Vec::<u8>::MEMORY;

    fn encode_data(&self, writer: &mut Writer) -> Result<(), PakError> {
        writer.length(self.len);
        self.start.set(writer.position());
        Ok(())
    }
}
impl Pak for PayloadRange {
    fn decode_data(reader: &mut Reader<'_>) -> Result<Self, PakError> {
        let len = reader.slice()?.len();
        let start = reader.position() - len;
        Ok(Self {
            start: Cell::new(start),
            len,
        })
    }
}

shows! {
    ['a] Payload<'a> (payload => len: payload.len());
}
