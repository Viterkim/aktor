use alloc::{borrow::Cow, vec::Vec};
use core::ops::{Deref, Range};
use er::*;
#[cfg(aktor_browser_workers)]
use pakke::same_program::Sent;
use pakke::{Encode, PakError, Writer};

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
            // Without `black_box` rustc can optimize away the last write before drop.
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
    type Bytes = Vec<u8>;

    const INLINE: usize = Vec::<u8>::INLINE;
    const MEMORY: usize = Vec::<u8>::MEMORY;

    fn encode_data(&self, writer: &mut Writer) -> Result<(), PakError> {
        writer.slice(self);
        Ok(())
    }
}

shows! {
    ['a] Payload<'a> (payload => len: payload.len());
}

// A frame without a payload starts with the variant tag. Keep 0xff free for compression in aktor-remote.
const HAS_PAYLOAD: u8 = 0xfe;

pub fn before_payload(header: &[u8]) -> Vec<u8> {
    let mut front = Vec::with_capacity(5 + header.len());
    front.push(HAS_PAYLOAD);
    front.extend_from_slice(&(header.len() as u32).to_le_bytes());
    front.extend_from_slice(header);
    front
}

#[derive(Er)]
struct SplitFrameErr {
    frame: usize,
    msg: &'static str,
}
pub fn header_of(frame: &[u8]) -> Result<Range<usize>, PakError> {
    let [HAS_PAYLOAD, rest @ ..] = frame else {
        return Ok(0..frame.len());
    };
    let broken = |msg| PakError::new(SplitFrameErr::new(frame.len(), msg));

    let (len, rest) = rest
        .split_first_chunk()
        .ok_or_else(|| broken("truncated frame header length (expected 4 bytes)"))?;
    let len = u32::from_le_bytes(*len) as usize;
    if len > rest.len() {
        return Err(broken(
            "the declared header length exceeds the remaining frame size",
        ));
    }

    Ok(5..5 + len)
}

impl Payload<'static> {
    pub fn behind(mut self, header: &Range<usize>, len: usize) -> Result<Self, PakError> {
        if self.bytes.len().checked_sub(header.end) != Some(len) {
            let msg = "payload length differs from the length in the frame header";
            return Err(PakError::new(SplitFrameErr::new(self.bytes.len(), msg)));
        }

        self.start = header.end;
        Ok(self)
    }
}
