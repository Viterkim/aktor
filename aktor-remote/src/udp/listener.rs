use super::*;

const RELEASE: Duration = Duration::from_millis(50);
pub const IDLE: Duration = limit(30, 1000);
// uTP needs about a second to notice that a client never heard our first answer.
pub const HALF_OPEN: Duration = Duration::from_secs(2);

// uTP has no keepalive and takes a slow call for a dead peer, so a working server sends `Alive`.
pub const HEARTBEAT: Duration = limit(15, 500);

#[derive(Er)]
pub struct AcceptUdpErr;
impl Socket {
    pub async fn accept(&self) -> ErResult<(Stream, SocketAddr), AcceptUdpErr> {
        let stream = self.socket.accept().await.er(())?;
        let peer = stream.remote_addr();

        Ok((self.wrap(stream, None), peer))
    }
}

impl Stream {
    /// uTP hands us a client with its first packet, before we know that it hears us. TCP never does.
    pub fn is_half_open(&self) -> bool {
        self.heard.is_none()
    }
}

impl Socket {
    pub async fn settle(&self, within: Duration) {
        let socket = Arc::downgrade(&self.socket);

        // The listener holds the socket too.
        let_go(&socket, DISPATCHER + 1, FIN.min(within / 2)).await;
    }
}

#[derive(Er)]
pub struct CloseUdpErr {
    pub timeout: Duration,
    pub still_open: usize,
}
impl Socket {
    pub async fn close(self, within: Duration) -> ErResult<(), CloseUdpErr> {
        self.life.cancel.cancel();

        let within = within.max(RELEASE);
        let_go(&Arc::downgrade(&self.socket), 1, within).await;

        let still_open = Arc::strong_count(&self.socket) - 1;
        if still_open > 0 {
            er_bail!((within, still_open));
        }

        Ok(())
    }
}
