use super::*;
use er::*;
use std::{
    io,
    pin::Pin,
    task::{Context, Poll},
};
use tokio::io::AsyncWrite;

struct ShortWriter {
    bytes: Vec<u8>,
    vectored: bool,
}
impl AsyncWrite for ShortWriter {
    fn poll_write(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        let count = bytes.len().min(3);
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
        let mut left = 3;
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
async fn short_writes() -> ErTest {
    let payload = noise(2000);
    let message = wire::Message::Call {
        id: 511,
        operation: "echo".into(),
        input: payload.as_slice().into(),
    };
    let encoded = pakke::encode(&message).er_test()?;
    let mut expected = (encoded.len() as u32).to_be_bytes().to_vec();
    expected.extend_from_slice(&encoded);
    let frame = wire::Frame::encode(message, wire::MAX_FRAME)?;

    for vectored in [false, true] {
        let mut writer = ShortWriter {
            bytes: Vec::new(),
            vectored,
        };

        frame.write(&mut writer).await?;
        assert!(writer.bytes == expected);
    }

    Ok(())
}

#[tokio::test]
async fn reuse_received_frame() -> ErTest {
    let frames = wire::FrameReader::default();
    let mut stream = Vec::new();

    // A payload would take the buffer with it, and then there's nothing to reuse.
    let names = ["a".repeat(200), "b".repeat(100)];

    for name in &names {
        let message = wire::Message::Latest {
            operation: name.clone(),
            session: None,
            generation: 1,
        };
        wire::write(&mut stream, message, wire::MAX_FRAME).await?;
    }

    let mut reader = stream.as_slice();
    for expected in names {
        let wire::Message::Latest { operation, .. } =
            frames.read(&mut reader, wire::MAX_FRAME).await?
        else {
            panic!("wrong message");
        };
        assert_eq!(operation, expected);
    }

    Ok(())
}

#[tokio::test]
async fn compressed() -> ErTest {
    use crate::{packet, wire::Message};

    // All zeroes would compress so well we'd exceed MAX_RATIO and send the buffer uncompressed.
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
    let raw = pakke::encode(&message).er_test()?;
    let packed = wire::Frame::encode(message, wire::MAX_FRAME)?
        .compress(true)
        .joined();
    assert!(packed.len() < raw.len() / 2);
    let mut framed = (packed.len() as u32).to_be_bytes().to_vec();
    framed.extend_from_slice(&packed);

    let handshake = wire::FrameReader::default()
        .read_handshake(&mut framed.as_slice())
        .await;
    er_assert_err!(handshake, error if error.cause == AktorRemoteCause::Protocol);

    let Message::Call { input, .. } = wire::read(&mut framed.as_slice(), raw.len()).await? else {
        panic!("wrong message");
    };
    assert_eq!(&*input, value);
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
