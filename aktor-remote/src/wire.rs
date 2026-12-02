use crate::{Cause, WireFailure, packet};
use aktor::{
    AktorData,
    data::frame::{Payload, PayloadRange},
    worker::Operations,
};
use er::*;
use std::{borrow::Cow, io, sync::Mutex, time::Duration};
use tokio::{
    io::{AsyncBufRead, AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    time::timeout,
};

pub const VERSION: u32 = 0;
pub const MAX_FRAME: usize = 4 * 1024 * 1024;
pub const MIN_FRAME: usize = 128;
pub const MAX_HANDSHAKE: usize = 1024 * 1024;

pub type Message<'a> = Envelope<'a, Payload<'a>>;

#[derive(AktorData)]
pub enum Envelope<'a, P> {
    Hello {
        version: u32,
        build: String,
        operations: Operations,
        max_frame: u32,
    },
    Ready {
        max_frame: u32,
    },
    Reject(WireFailure),
    Call {
        id: u64,
        operation: Cow<'a, str>,
        input: P,
    },
    Answer {
        id: u64,
        output: Result<P, WireFailure>,
    },
    Admitted {
        id: u64,
    },
    Latest {
        operation: String,
        session: Option<[u8; 16]>,
        generation: u64,
    },
    LatestReady {
        session: [u8; 16],
    },
    LatestExpired,
    Update {
        session: [u8; 16],
        revision: u64,
        input: P,
    },
    LatestSeen {
        revision: u64,
    },
    LatestAnswer {
        revision: u64,
        output: Result<P, WireFailure>,
    },
    /// A call that only wants admission. The server says Admitted and nothing after it, so the
    /// connection is free again while the actor still runs the work.
    Cast {
        id: u64,
        operation: Cow<'a, str>,
        input: P,
    },
    LatestClosed,
    DeliveryReceived(aktor::FailureId),
    Detach {
        id: u64,
    },
}

impl<'a, P> Envelope<'a, P> {
    fn payload(&self) -> Option<&P> {
        match self {
            Self::Call { input, .. } | Self::Cast { input, .. } | Self::Update { input, .. } => {
                Some(input)
            }
            Self::Answer { output, .. } | Self::LatestAnswer { output, .. } => output.as_ref().ok(),
            _ => None,
        }
    }

    fn map<Q>(self, payload: impl FnOnce(P) -> Q) -> Envelope<'a, Q> {
        match self {
            Self::Hello {
                version,
                build,
                operations,
                max_frame,
            } => Envelope::Hello {
                version,
                build,
                operations,
                max_frame,
            },
            Self::Ready { max_frame } => Envelope::Ready { max_frame },
            Self::Reject(failure) => Envelope::Reject(failure),
            Self::Call {
                id,
                operation,
                input,
            } => Envelope::Call {
                id,
                operation,
                input: payload(input),
            },
            Self::Cast {
                id,
                operation,
                input,
            } => Envelope::Cast {
                id,
                operation,
                input: payload(input),
            },
            Self::Answer { id, output } => Envelope::Answer {
                id,
                output: output.map(payload),
            },
            Self::Admitted { id } => Envelope::Admitted { id },
            Self::Latest {
                operation,
                session,
                generation,
            } => Envelope::Latest {
                operation,
                session,
                generation,
            },
            Self::LatestReady { session } => Envelope::LatestReady { session },
            Self::LatestExpired => Envelope::LatestExpired,
            Self::Update {
                session,
                revision,
                input,
            } => Envelope::Update {
                session,
                revision,
                input: payload(input),
            },
            Self::LatestSeen { revision } => Envelope::LatestSeen { revision },
            Self::LatestAnswer { revision, output } => Envelope::LatestAnswer {
                revision,
                output: output.map(payload),
            },
            Self::LatestClosed => Envelope::LatestClosed,
            Self::DeliveryReceived(id) => Envelope::DeliveryReceived(id),
            Self::Detach { id } => Envelope::Detach { id },
        }
    }
}

#[derive(Er)]
pub enum FrameLimitErr {
    TooSmall { limit: usize, min: usize },
    TooLarge { limit: usize, max: usize },
}
pub fn validate(max_frame: usize) -> ErResult<(), FrameLimitErr> {
    if max_frame < MIN_FRAME {
        er_bail!(FrameLimitErr::TooSmall {
            limit: max_frame,
            min: MIN_FRAME
        });
    }

    if max_frame > u32::MAX as usize {
        er_bail!(FrameLimitErr::TooLarge {
            limit: max_frame,
            max: u32::MAX as usize
        });
    }

    Ok(())
}

#[derive(Er)]
pub enum EncodeFrameErr {
    Encode,
    TooLarge { size: usize, limit: usize },
}
pub struct Frame<'a> {
    pub header: Vec<u8>,
    pub payload: Payload<'a>,
}
impl From<Vec<u8>> for Frame<'_> {
    fn from(header: Vec<u8>) -> Self {
        Self {
            header,
            payload: Default::default(),
        }
    }
}
impl<'a> Frame<'a> {
    pub fn encode(message: Message<'a>, limit: usize) -> ErResult<Self, EncodeFrameErr> {
        let (header, payload) = Self::split(message);
        Self::from_parts(&header, payload, limit)
    }

    pub fn split(message: Message<'a>) -> (Envelope<'a, usize>, Payload<'a>) {
        let mut payload = Payload::default();
        let header = message.map(|bytes| {
            let len = bytes.len();
            payload = bytes;
            len
        });
        (header, payload)
    }

    pub fn from_parts(
        header: &Envelope<'_, usize>,
        payload: Payload<'a>,
        limit: usize,
    ) -> ErResult<Self, EncodeFrameErr> {
        let header = aktor::data::encode(header).er(EncodeFrameErr::encode)?;
        let frame = Self { header, payload };
        let size = frame.len();

        if size > limit {
            er_bail!(EncodeFrameErr::TooLarge { size, limit });
        }
        Ok(frame)
    }

    pub fn len(&self) -> usize {
        self.header.len() + self.payload.len()
    }

    pub fn joined(mut self) -> Vec<u8> {
        self.header.extend_from_slice(&self.payload);
        self.header
    }

    pub fn compress(self, enabled: bool) -> Self {
        if enabled { packet::encode(self) } else { self }
    }

    pub async fn write<W: AsyncWrite + Unpin>(
        &self,
        stream: &mut W,
    ) -> ErResult<(), WriteBytesErr> {
        write_parts(stream, &self.header, &self.payload).await
    }
}

#[cfg(test)]
pub fn encode(message: &Message<'_>, limit: usize) -> ErResult<Vec<u8>, EncodeFrameErr> {
    let bytes = aktor::data::encode(message).er(EncodeFrameErr::encode)?;
    if bytes.len() > limit {
        er_bail!(EncodeFrameErr::TooLarge {
            size: bytes.len(),
            limit
        });
    }
    Ok(bytes)
}

#[derive(Er)]
pub struct WriteFrameErr {
    pub cause: Cause,
}
pub async fn write<W: AsyncWrite + Unpin>(
    stream: &mut W,
    message: Message<'_>,
    limit: usize,
) -> ErResult<(), WriteFrameErr> {
    let frame = Frame::encode(message, limit).er(Cause::Codec)?;
    frame.write(stream).await.er(Cause::Connection)
}

#[derive(Er)]
pub enum WriteBytesErr {
    Write,
    WriteZero,
}
async fn write_parts<W: AsyncWrite + Unpin>(
    stream: &mut W,
    header: &[u8],
    payload: &[u8],
) -> ErResult<(), WriteBytesErr> {
    let prefix = ((header.len() + payload.len()) as u32).to_be_bytes();
    if !stream.is_write_vectored() {
        let mut first = [0; 1024];
        first[..4].copy_from_slice(&prefix);
        let head = header.len().min(first.len() - 4);
        first[4..4 + head].copy_from_slice(&header[..head]);
        let body = payload.len().min(first.len() - 4 - head);
        first[4 + head..4 + head + body].copy_from_slice(&payload[..body]);

        stream
            .write_all(&first[..4 + head + body])
            .await
            .er(WriteBytesErr::write)?;
        stream
            .write_all(&header[head..])
            .await
            .er(WriteBytesErr::write)?;
        return stream
            .write_all(&payload[body..])
            .await
            .er(WriteBytesErr::write);
    }

    let mut parts = [
        io::IoSlice::new(&prefix),
        io::IoSlice::new(header),
        io::IoSlice::new(payload),
    ];
    let mut remaining = &mut parts[..];
    while !remaining.is_empty() {
        let count = stream
            .write_vectored(remaining)
            .await
            .er(WriteBytesErr::write)?;
        if count == 0 {
            er_bail!(WriteBytesErr::WriteZero);
        }
        io::IoSlice::advance_slices(&mut remaining, count);
    }
    Ok(())
}

#[derive(Er)]
pub struct WriteReplyErr {
    pub cause: Cause,
}
pub async fn write_reply<W: AsyncWrite + Unpin>(
    stream: &mut W,
    frame: &Frame<'_>,
    duration: Duration,
) -> ErResult<(), WriteReplyErr> {
    let written = timeout(duration, frame.write(stream))
        .await
        .er(Cause::Timeout)?;

    written.er(Cause::Connection)
}

#[derive(Er)]
struct FrameSizeErr {
    size: usize,
    limit: usize,
}

#[derive(Default)]
pub struct FrameReader {
    // Keep one allocation within the default frame limit, even when a peer can send larger frames.
    cached: Mutex<Vec<u8>>,
}
#[derive(Er)]
pub struct ReadFrameErr {
    pub cause: Cause,
    pub msg: &'static str,
}
impl FrameReader {
    pub async fn read<R: AsyncRead + Unpin>(
        &self,
        stream: &mut R,
        limit: usize,
    ) -> ErResult<Message<'static>, ReadFrameErr> {
        let length = stream
            .read_u32()
            .await
            .er((Cause::Connection, "read frame length"))? as usize;

        self.read_body(stream, length, limit, true)
            .await
            .er_with(|err| (err.cause, "read frame body"))
    }
}

#[derive(Er)]
pub struct ReadHandshakeErr {
    pub cause: Cause,
    pub msg: &'static str,
}
impl FrameReader {
    pub async fn read_handshake<R: AsyncBufRead + Unpin>(
        &self,
        stream: &mut R,
    ) -> ErResult<Option<Message<'static>>, ReadHandshakeErr> {
        let buffered = stream
            .fill_buf()
            .await
            .er((Cause::Connection, "read handshake"))?;
        if buffered.is_empty() {
            return Ok(None);
        }

        let length = stream
            .read_u32()
            .await
            .er((Cause::Connection, "read handshake length"))? as usize;

        self.read_body(stream, length, MAX_HANDSHAKE, false)
            .await
            .er_with(|err| (err.cause, "read handshake body"))
            .map(Some)
    }
}

#[derive(Er)]
pub struct ReadIdleErr {
    pub cause: Cause,
    pub msg: &'static str,
}
impl FrameReader {
    pub async fn read_idle<R: AsyncRead + Unpin>(
        &self,
        stream: &mut R,
        limit: usize,
        duration: Duration,
    ) -> ErResult<Option<Message<'static>>, ReadIdleErr> {
        let mut first = [0];
        let read = stream
            .read(&mut first)
            .await
            .er((Cause::Connection, "read frame"))?;
        if read == 0 {
            return Ok(None);
        }

        timeout(duration, async {
            let mut prefix = [first[0], 0, 0, 0];

            stream
                .read_exact(&mut prefix[1..])
                .await
                .er((Cause::Connection, "read frame length"))?;

            self.read_body(stream, u32::from_be_bytes(prefix) as usize, limit, true)
                .await
                .er_with(|err| ReadIdleErr::new(err.cause, "read idle frame body"))
        })
        .await
        .er((Cause::Timeout, "remote frame timed out"))?
        .map(Some)
    }
}

#[derive(Er)]
pub struct ReadBodyErr {
    pub cause: Cause,
    pub msg: &'static str,
}
impl FrameReader {
    async fn read_body<R: AsyncRead + Unpin>(
        &self,
        stream: &mut R,
        length: usize,
        limit: usize,
        compressed: bool,
    ) -> ErResult<Message<'static>, ReadBodyErr> {
        if length > limit {
            er_bail!(
                ReadBodyErr::new(Cause::Protocol, "remote frame exceeds the configured limit"),
                FrameSizeErr::new(length, limit)
            );
        }

        let mut small = [0; 64];
        let mut large = Vec::new();
        let buffer = if let Some(bytes) = small.get_mut(..length) {
            stream
                .read_exact(bytes)
                .await
                .er((Cause::Connection, "read frame"))?;
            bytes
        } else {
            large = std::mem::take(
                &mut *self
                    .cached
                    .lock()
                    .unwrap_or_else(|error| error.into_inner()),
            );

            while large.len() < length {
                let remaining = length - large.len();

                if large.len() == large.capacity() {
                    let additional = large.len().max(4096).min(remaining);

                    large
                        .try_reserve_exact(additional)
                        .er((Cause::Codec, "reserve frame"))?;
                }

                let read = stream
                    .take(remaining as u64)
                    .read_buf(&mut large)
                    .await
                    .er((Cause::Connection, "read frame"))?;

                if read == 0 {
                    er_bail!(ReadBodyErr::new(
                        Cause::Connection,
                        "remote stream ended inside a frame"
                    ));
                }
            }

            &mut large
        };

        let bytes = match compressed {
            true => packet::decode(buffer, limit).er((Cause::Codec, "unpack frame"))?,
            false => Cow::Borrowed(&*buffer),
        };
        let message = match bytes {
            Cow::Borrowed(bytes) if length <= 64 => {
                aktor::data::decode(bytes).er((Cause::Protocol, "decode frame"))?
            }
            bytes => {
                let header: Envelope<'_, PayloadRange> =
                    aktor::data::decode(&bytes).er((Cause::Protocol, "decode frame"))?;
                let mut payload = Payload::default();
                if let Some(range) = header.payload() {
                    let frame = match bytes {
                        Cow::Owned(frame) => frame,
                        Cow::Borrowed(_) => std::mem::take(&mut large),
                    };
                    payload = range.own(frame).er((Cause::Protocol, "decode payload"))?;
                }
                header.map(|_| payload)
            }
        };

        if large.capacity() != 0 && large.capacity() <= MAX_FRAME {
            large.clear();

            let mut cached = self
                .cached
                .lock()
                .unwrap_or_else(|error| error.into_inner());

            if large.capacity() > cached.capacity() {
                std::mem::swap(&mut large, &mut cached);
            }
        }

        Ok(message)
    }
}

#[cfg(test)]
pub async fn read<R: AsyncRead + Unpin>(
    stream: &mut R,
    limit: usize,
) -> ErResult<Message<'static>, ReadFrameErr> {
    FrameReader::default().read(stream, limit).await
}
