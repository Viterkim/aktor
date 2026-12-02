use super::*;
use er::*;
use std::{
    io,
    pin::Pin,
    task::{Context, Poll},
};
use tokio::io::AsyncWrite;

struct Broken {
    bytes: Vec<u8>,
    limit: usize,
    vectored: bool,
}
impl AsyncWrite for Broken {
    fn poll_write(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        let count = bytes.len().min(self.limit - self.bytes.len());
        if count == 0 {
            return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
        }
        self.bytes.extend_from_slice(&bytes[..count]);
        Poll::Ready(Ok(count))
    }

    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn is_write_vectored(&self) -> bool {
        self.vectored
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        assert!(self.vectored);
        let mut left = (self.limit - self.bytes.len()).min(3);
        if left == 0 {
            return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
        }

        let mut written = 0;
        for bytes in bufs {
            let count = bytes.len().min(left);
            self.bytes.extend_from_slice(&bytes[..count]);
            written += count;
            left -= count;
        }
        Poll::Ready(Ok(written))
    }
}

#[tokio::test]
async fn incomplete() -> ErTest {
    let payload = [7; 32];
    let message = wire::Message::Call {
        id: 511,
        operation: "echo".into(),
        input: payload.as_slice().into(),
    };
    let encoded = aktor::data::encode(&message).er_test()?;
    let mut expected = (encoded.len() as u32).to_be_bytes().to_vec();
    expected.extend_from_slice(&encoded);
    let frame = wire::Frame::encode(message, wire::MAX_FRAME)?;

    for vectored in [false, true] {
        for limit in [2, 8, 24, expected.len()] {
            let mut writer = Broken {
                bytes: Vec::new(),
                limit,
                vectored,
            };

            if limit < expected.len() {
                er_assert_err!(frame.write(&mut writer).await, wire::WriteBytesErr::Write);
            } else {
                frame.write(&mut writer).await?;
            }
            assert_eq!(writer.bytes, expected[..limit]);
        }
    }

    Ok(())
}

#[tokio::test]
async fn trailing_bytes() -> ErTest {
    let mut bytes = wire::encode(&wire::Message::Admitted { id: 1 }, wire::MAX_FRAME)?;
    bytes.push(0);
    let mut framed = (bytes.len() as u32).to_be_bytes().to_vec();
    framed.extend(bytes);
    assert_eq!(
        er_assert_err!(wire::read(&mut framed.as_slice(), wire::MAX_FRAME).await)
            .top
            .cause,
        Cause::Protocol
    );

    Ok(())
}
#[tokio::test]
async fn reuse_received_frame() -> ErTest {
    let frames = wire::FrameReader::default();
    let mut stream = Vec::new();
    let inputs = [vec![11; 128 * 1024], vec![23; 8192]];

    for input in &inputs {
        let message = wire::Message::Call {
            id: 1,
            operation: "echo".into(),
            input: input.as_slice().into(),
        };
        wire::write(&mut stream, message, wire::MAX_FRAME).await?;
    }

    let mut reader = stream.as_slice();
    for expected in inputs {
        let wire::Message::Call { input, .. } = frames.read(&mut reader, wire::MAX_FRAME).await?
        else {
            panic!("wrong message");
        };
        assert_eq!(&*input, expected);
    }

    Ok(())
}

#[tokio::test]
async fn compressed() -> ErTest {
    use crate::{packet, wire::Message};

    // Patterned like real traffic. A buffer of one repeated byte goes uncompressed, its ratio is
    // past what a receiver accepts.
    let mut seed = 17_u32;
    let value: Vec<u8> = (0..65536)
        .map(|index| {
            seed = seed.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            if index % 64 < 4 {
                (seed >> 24) as u8
            } else {
                0
            }
        })
        .collect();
    let message = Message::Call {
        id: 1,
        operation: "echo".into(),
        input: value.as_slice().into(),
    };
    let raw = wire::encode(&message, wire::MAX_FRAME)?;
    let packed = wire::Frame::encode(message, wire::MAX_FRAME)?
        .compress(true)
        .joined();
    assert!(packed.len() < raw.len() / 2);
    let mut framed = (packed.len() as u32).to_be_bytes().to_vec();
    framed.extend_from_slice(&packed);

    let handshake = wire::FrameReader::default()
        .read_handshake(&mut framed.as_slice())
        .await;
    er_assert_err!(handshake, error if error.cause == Cause::Protocol);

    let Message::Call { input, .. } = wire::read(&mut framed.as_slice(), raw.len()).await? else {
        panic!("wrong message");
    };
    assert_eq!(&*input, value);
    er_assert_err!(
        packet::decode(&packed, raw.len() - 1),
        packet::DecodePacketErr::DecodedTooLarge { .. }
    );

    er_assert_err!(
        packet::decode(&[255], wire::MAX_FRAME),
        packet::DecodePacketErr::Truncated { .. }
    );
    er_assert_err!(
        packet::decode(&[255, 0xff, 0xff, 0xff, 0xff, 0], wire::MAX_FRAME),
        packet::DecodePacketErr::DecodedTooLarge { .. }
    );
    er_assert_err!(
        packet::decode(&[255, 10, 0, 0, 0, 255], wire::MAX_FRAME),
        packet::DecodePacketErr::Decompress
    );

    Ok(())
}
