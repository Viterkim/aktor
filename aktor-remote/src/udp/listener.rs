use super::*;

const MIN_CLOSE_TIMEOUT: Duration = Duration::from_millis(50);
pub const IDLE: Duration = limit(30, 1000);
// uTP needs about a second to detect a lost handshake reply.
pub const HALF_OPEN: Duration = Duration::from_secs(2);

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
    pub fn is_half_open(&self) -> bool {
        self.last_read.is_none()
    }
}

impl Socket {
    pub async fn wait_for_fin(&self, budget: Option<Duration>) {
        let socket = Arc::downgrade(&self.socket);
        let timeout = budget.map_or(FIN_TIMEOUT, |limit| FIN_TIMEOUT.min(limit / 2));

        wait_for_release(&socket, DISPATCHER + 1, Some(timeout)).await;
    }
}

#[derive(Er)]
pub struct CloseUdpErr {
    pub timeout: Duration,
    pub still_open: usize,
}
impl Socket {
    pub async fn close(self, budget: Option<Duration>) -> ErResult<(), CloseUdpErr> {
        self.guard.cancel.cancel();

        let timeout = budget.map(|limit| limit.max(MIN_CLOSE_TIMEOUT));
        wait_for_release(&Arc::downgrade(&self.socket), 1, timeout).await;

        let still_open = Arc::strong_count(&self.socket) - 1;
        if let Some(timeout) = timeout
            && still_open > 0
        {
            er_bail!((timeout, still_open));
        }

        Ok(())
    }
}
