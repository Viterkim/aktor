use crate::{
    AktorRemoteCause,
    wire::{Frame, FrameReader, Message},
};
use er::*;
use std::time::Duration;
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite},
    time::timeout,
};

#[derive(Er)]
pub struct WriteReplyErr {
    #[er(fmt_skip)]
    pub cause: AktorRemoteCause,
    pub size: usize,
    pub timeout: Duration,
}
pub async fn write_reply<W: AsyncWrite + Unpin>(
    stream: &mut W,
    frame: &Frame<'_>,
    duration: Duration,
) -> ErResult<(), WriteReplyErr> {
    let size = frame.len();
    let written = timeout(duration, frame.write(stream)).await.er((
        AktorRemoteCause::Timeout,
        size,
        duration,
    ))?;

    written.er((AktorRemoteCause::Connection, size, duration))
}

#[derive(Er)]
pub struct ReadIdleErr {
    #[er(fmt_skip)]
    pub cause: AktorRemoteCause,
    pub msg: &'static str,
    pub timeout: Duration,
}
impl FrameReader {
    pub async fn read_idle<R: AsyncRead + Unpin>(
        &self,
        stream: &mut R,
        limit: usize,
        duration: Duration,
    ) -> ErResult<Option<Message<'static>>, ReadIdleErr> {
        let mut first = [0];
        let read = stream.read(&mut first).await.er((
            AktorRemoteCause::Connection,
            "read frame",
            duration,
        ))?;
        if read == 0 {
            return Ok(None);
        }

        timeout(duration, async {
            let mut prefix = [first[0], 0, 0, 0];

            stream.read_exact(&mut prefix[1..]).await.er((
                AktorRemoteCause::Connection,
                "read frame length",
                duration,
            ))?;

            self.read_body(stream, u32::from_be_bytes(prefix) as usize, limit, true)
                .await
                .er_with::<ReadIdleErr>(|err| (err.cause, "read idle frame body", duration))
        })
        .await
        .er((
            AktorRemoteCause::Timeout,
            "remote frame timed out",
            duration,
        ))?
        .map(Some)
    }
}
