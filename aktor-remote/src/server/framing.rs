use crate::{
    AktorRemoteCause,
    wire::{Frame, FrameReader, Message},
};
use er::*;
use std::time::Duration;
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite},
    sync::watch,
    time::{sleep, timeout},
};

pub type Stopping = watch::Receiver<Option<Duration>>;

pub async fn before_close<F: Future>(stopping: &Stopping, work: F) -> Option<F::Output> {
    let mut stopping = stopping.clone();
    let shutdown_timeout = async {
        let grace = stopping
            .wait_for(Option::is_some)
            .await
            .ok()
            .and_then(|grace| *grace);
        sleep(grace.unwrap_or(Duration::MAX)).await;
    };

    tokio::select! {
        biased;
        done = work => Some(done),
        () = shutdown_timeout => None,
    }
}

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
    timeout(duration, frame.write(stream))
        .await
        .er((AktorRemoteCause::Timeout, size, duration))?
        .er((AktorRemoteCause::Connection, size, duration))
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
