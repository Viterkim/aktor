use crate::{AktorRemoteCause, WireFailure, lock::Mutex, packet};
use aktor::{
    Pak,
    frame::{Payload, before_payload, header_of},
    worker::Operations,
};
use er::*;
use std::{borrow::Cow, io};
use tokio::io::{
    AsyncBufRead, AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt,
};

pub const VERSION: u32 = 4;
pub const MAX_FRAME: usize = 4 * 1024 * 1024;
pub const MIN_FRAME: usize = 128;
pub const MAX_HANDSHAKE: usize = 1024 * 1024;

// Don't allocate the whole claimed length before the bytes arrive.
const FIRST_RESERVE: usize = 256 * 1024;

pub type Message<'a> = Envelope<'a, Payload<'a>>;

#[derive(Pak)]
pub enum Envelope<'a, P> {
    Hello {
        version: u32,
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
    LatestProgress(Progress),
    LatestAnswer {
        revision: u64,
        output: Result<P, WireFailure>,
    },
    LatestClosed,
    Alive,
}

#[derive(Clone, Copy, Default, PartialEq, Pak)]
pub struct Progress {
    pub seen: u64,
    pub done: u64,
}

#[derive(Er)]
pub struct UnexpectedMessageErr {
    pub expected: &'static str,
    pub received: &'static str,
}
impl<'a, P> Envelope<'a, P> {
    pub fn unexpected(&self, expected: &'static str) -> UnexpectedMessageErr {
        let received = match self {
            Self::Hello { .. } => "Hello",
            Self::Ready { .. } => "Ready",
            Self::Reject(_) => "Reject",
            Self::Call { .. } => "Call",
            Self::Answer { .. } => "Answer",
            Self::Latest { .. } => "Latest",
            Self::LatestReady { .. } => "LatestReady",
            Self::LatestExpired => "LatestExpired",
            Self::Update { .. } => "Update",
            Self::LatestProgress(_) => "LatestProgress",
            Self::LatestAnswer { .. } => "LatestAnswer",
            Self::LatestClosed => "LatestClosed",
            Self::Alive => "Alive",
        };

        UnexpectedMessageErr::new(expected, received)
    }

    fn payload(&self) -> Option<&P> {
        match self {
            Self::Call { input, .. } | Self::Update { input, .. } => Some(input),
            Self::Answer { output, .. } | Self::LatestAnswer { output, .. } => output.as_ref().ok(),
            _ => None,
        }
    }

    fn map<Q>(self, payload: impl FnOnce(P) -> Q) -> Envelope<'a, Q> {
        match self {
            Self::Hello {
                version,
                operations,
                max_frame,
            } => Envelope::Hello {
                version,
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
            Self::Answer { id, output } => Envelope::Answer {
                id,
                output: output.map(payload),
            },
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
            Self::LatestProgress(progress) => Envelope::LatestProgress(progress),
            Self::LatestAnswer { revision, output } => Envelope::LatestAnswer {
                revision,
                output: output.map(payload),
            },
            Self::LatestClosed => Envelope::LatestClosed,
            Self::Alive => Envelope::Alive,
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
        let has_payload = header.payload().is_some();
        let header = pakke::encode(header)
            .er_report()
            .er(EncodeFrameErr::encode)?;
        let header = if has_payload {
            before_payload(&header)
        } else {
            header
        };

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

    pub async fn write<W: AsyncWrite + Unpin>(&self, stream: &mut W) -> io::Result<()> {
        let header = &self.header;
        let payload = &self.payload;
        let prefix = (self.len() as u32).to_be_bytes();

        if !stream.is_write_vectored() {
            let mut first = [0; 1024];
            first[..4].copy_from_slice(&prefix);
            let head = header.len().min(first.len() - 4);
            first[4..4 + head].copy_from_slice(&header[..head]);
            let body = payload.len().min(first.len() - 4 - head);
            first[4 + head..4 + head + body].copy_from_slice(&payload[..body]);

            stream.write_all(&first[..4 + head + body]).await?;
            stream.write_all(&header[head..]).await?;
            return stream.write_all(&payload[body..]).await;
        }

        let mut parts = [
            io::IoSlice::new(&prefix),
            io::IoSlice::new(header),
            io::IoSlice::new(payload),
        ];
        let mut remaining = &mut parts[..];
        while !remaining.is_empty() {
            let count = stream.write_vectored(remaining).await?;
            if count == 0 {
                return Err(io::ErrorKind::WriteZero.into());
            }
            io::IoSlice::advance_slices(&mut remaining, count);
        }

        Ok(())
    }
}

#[derive(Er)]
pub struct WriteFrameErr {
    #[er(fmt_skip)]
    pub cause: AktorRemoteCause,
}
pub async fn write<W: AsyncWrite + Unpin>(
    stream: &mut W,
    message: Message<'_>,
    limit: usize,
) -> ErResult<(), WriteFrameErr> {
    let frame = Frame::encode(message, limit).er(AktorRemoteCause::Codec)?;
    frame.write(stream).await.er(AktorRemoteCause::Connection)
}

#[derive(Default)]
pub struct FrameReader {
    cached: Mutex<Vec<u8>>,
}
#[derive(Er)]
pub struct ReadFrameErr {
    #[er(fmt_skip)]
    pub cause: AktorRemoteCause,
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
            .er((AktorRemoteCause::Connection, "read frame length"))? as usize;

        self.read_body(stream, length, limit, true)
            .await
            .er_with(|err| (err.cause, "read frame body"))
    }
}

#[derive(Er)]
pub struct ReadHandshakeErr {
    #[er(fmt_skip)]
    pub cause: AktorRemoteCause,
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
            .er((AktorRemoteCause::Connection, "read handshake"))?;
        if buffered.is_empty() {
            return Ok(None);
        }

        let length = stream
            .read_u32()
            .await
            .er((AktorRemoteCause::Connection, "read handshake length"))?
            as usize;

        self.read_body(stream, length, MAX_HANDSHAKE, false)
            .await
            .er_with(|err| (err.cause, "read handshake body"))
            .map(Some)
    }
}

#[derive(Er)]
pub struct ReadBodyErr {
    #[er(fmt_skip)]
    pub cause: AktorRemoteCause,
    pub msg: &'static str,
    pub length: usize,
    pub limit: usize,
}
impl FrameReader {
    pub async fn read_body<R: AsyncRead + Unpin>(
        &self,
        stream: &mut R,
        length: usize,
        limit: usize,
        compressed: bool,
    ) -> ErResult<Message<'static>, ReadBodyErr> {
        if length > limit {
            er_bail!((
                AktorRemoteCause::Protocol,
                "remote frame exceeds the configured limit",
                length,
                limit
            ));
        }

        let mut small = [0; 64];
        let mut large = Vec::new();
        let buffer = if let Some(bytes) = small.get_mut(..length) {
            stream.read_exact(bytes).await.er((
                AktorRemoteCause::Connection,
                "read frame",
                length,
                limit,
            ))?;
            bytes
        } else {
            large = std::mem::take(&mut *self.cached.lock());

            while large.len() < length {
                let remaining = length - large.len();

                if large.is_empty() || large.len() == large.capacity() {
                    let additional = large
                        .len()
                        .saturating_mul(3)
                        .max(FIRST_RESERVE)
                        .min(remaining);

                    large.try_reserve_exact(additional).er((
                        AktorRemoteCause::Codec,
                        "reserve frame",
                        length,
                        limit,
                    ))?;
                }

                let read = stream
                    .take(remaining as u64)
                    .read_buf(&mut large)
                    .await
                    .er((AktorRemoteCause::Connection, "read frame", length, limit))?;

                if read == 0 {
                    er_bail!((
                        AktorRemoteCause::Connection,
                        "remote stream ended inside a frame",
                        length,
                        limit
                    ));
                }
            }

            &mut large
        };

        let bytes = if compressed {
            packet::decode(buffer, limit).er((
                AktorRemoteCause::Codec,
                "unpack frame",
                length,
                limit,
            ))?
        } else {
            Cow::Borrowed(&*buffer)
        };

        // Read the version first so the server can report ProtocolMismatch even if
        // the decoder can't parse the rest of an older Hello.
        if let [0, version @ ..128, ..] = *bytes
            && u32::from(version) != VERSION
        {
            return Ok(Message::Hello {
                version: version.into(),
                operations: Operations(Vec::new()),
                max_frame: MAX_HANDSHAKE as u32,
            });
        }

        let part =
            header_of(&bytes).er((AktorRemoteCause::Protocol, "split frame", length, limit))?;
        let header: Envelope<'_, usize> = pakke::decode(&bytes[part.clone()]).er_report().er((
            AktorRemoteCause::Protocol,
            "decode frame",
            length,
            limit,
        ))?;

        let mut payload = Payload::default();
        if let Some(&len) = header.payload() {
            let frame = match bytes {
                Cow::Owned(frame) => frame,
                Cow::Borrowed(bytes) if length <= 64 => bytes.to_vec(),
                Cow::Borrowed(_) => std::mem::take(&mut large),
            };
            payload = Payload::from(frame).behind(&part, len).er((
                AktorRemoteCause::Protocol,
                "read payload",
                length,
                limit,
            ))?;
        } else if part.end != bytes.len() {
            er_bail!((
                AktorRemoteCause::Protocol,
                "unexpected bytes after a header that declares no payload",
                length,
                limit
            ));
        }

        let message = header.map(|_| payload);

        if large.capacity() != 0 && large.capacity() <= MAX_FRAME {
            large.clear();

            let mut cached = self.cached.lock();

            if large.capacity() > cached.capacity() {
                std::mem::swap(&mut large, &mut cached);
            }
        }

        Ok(message)
    }
}

#[cfg(all(test, feature = "server"))]
pub async fn read<R: AsyncRead + Unpin>(
    stream: &mut R,
    limit: usize,
) -> ErResult<Message<'static>, ReadFrameErr> {
    FrameReader::default().read(stream, limit).await
}
