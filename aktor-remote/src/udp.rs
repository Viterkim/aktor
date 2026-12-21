use er::*;
use std::{
    io,
    net::SocketAddr,
    num::NonZeroUsize,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll, ready},
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncWrite, AsyncWriteExt, ReadBuf},
    runtime::Handle,
    sync::Semaphore,
    time::{Instant, sleep, timeout},
};
use tokio_util::sync::CancellationToken;
use utp::{SocketOpts, UtpSocketUdp, UtpStream};

const ACKED: Duration = Duration::from_secs(5);
const FIN: Duration = Duration::from_secs(1);
const RELEASE: Duration = Duration::from_millis(50);
const RECEIVE_WINDOW: usize = 1024 * 1024;

pub struct Socket {
    pub socket: Arc<UtpSocketUdp>,
    life: Arc<Life>,
    connecting: Semaphore,
}

// Closing streams still need the socket to retransmit replies and ack the peer's FIN.
struct Life {
    cancel: CancellationToken,
    runtime: Handle,
}
impl Drop for Life {
    fn drop(&mut self) {
        if self.cancel.is_cancelled() {
            return;
        }

        // The last stream's FIN still needs the client socket after its handle is gone.
        let cancel = self.cancel.clone().drop_guard();
        self.runtime.spawn(async move {
            sleep(FIN).await;
            drop(cancel);
        });
    }
}

pub struct Stream {
    inner: Option<UtpStream>,
    life: Arc<Life>,
}

#[derive(Er)]
pub enum BindUdpErr {
    Runtime,
    Capacity { capacity: usize },
    Bind,
}
impl Socket {
    pub async fn bind(address: SocketAddr, capacity: usize) -> ErResult<Self, BindUdpErr> {
        // uTP multiplies these itself and overflows on 32 bit.
        capacity
            .checked_mul(RECEIVE_WINDOW * 10 / 8)
            .er(|| BindUdpErr::capacity(capacity))?;

        let runtime = Handle::try_current().er(BindUdpErr::runtime)?;
        let options = SocketOpts {
            disable_nagle: true,
            max_live_vsocks: NonZeroUsize::new(capacity),
            vsock_rx_bufsize_bytes: NonZeroUsize::new(RECEIVE_WINDOW),
            ..Default::default()
        };
        let cancel = options.cancellation_token.clone();
        let socket = UtpSocketUdp::new_udp_with_opts(address, options, Default::default())
            .await
            .er(BindUdpErr::bind)?;

        Ok(Self {
            socket,
            // uTP tracks four handshakes per peer. Each client socket has one peer.
            connecting: Semaphore::new(4),
            life: Arc::new(Life { cancel, runtime }),
        })
    }
}

#[derive(Er)]
pub struct AcceptUdpErr;
impl Socket {
    pub async fn accept(&self) -> ErResult<Stream, AcceptUdpErr> {
        let stream = self.socket.accept().await.er(())?;

        Ok(self.wrap(stream))
    }
}

#[derive(Er)]
pub struct ConnectUdpErr;
impl Socket {
    pub async fn connect(&self, address: SocketAddr) -> ErResult<Stream, ConnectUdpErr> {
        let _slot = self.connecting.acquire().await.er(())?;
        let stream = self.socket.connect(address).await.er(())?;

        Ok(self.wrap(stream))
    }

    fn wrap(&self, stream: UtpStream) -> Stream {
        Stream {
            inner: Some(stream),
            life: self.life.clone(),
        }
    }

    pub async fn settle(&self, within: Duration) {
        let deadline = Instant::now() + FIN.min(within / 2);

        // The listener and the uTP dispatcher always hold one each.
        while Arc::strong_count(&self.socket) > 2 && Instant::now() < deadline {
            sleep(Duration::from_millis(1)).await;
        }
    }
}

#[derive(Er)]
pub struct CloseUdpErr;
impl Socket {
    pub async fn close(self, within: Duration) -> ErResult<(), CloseUdpErr> {
        self.life.cancel.cancel();

        let released = async {
            while Arc::strong_count(&self.socket) > 1 {
                sleep(Duration::from_millis(1)).await;
            }
        };

        if timeout(within.max(RELEASE), released).await.is_err()
            && Arc::strong_count(&self.socket) > 1
        {
            er_bail!(());
        }

        Ok(())
    }
}
impl Drop for Stream {
    fn drop(&mut self) {
        let Some(mut stream) = self.inner.take() else {
            return;
        };

        let life = self.life.clone();
        self.life.runtime.spawn(async move {
            let _ = tokio::time::timeout(ACKED, stream.flush()).await;

            drop(stream);
            drop(life);
        });
    }
}

fn closed() -> io::Error {
    io::Error::from(io::ErrorKind::NotConnected)
}

impl AsyncRead for Stream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match &mut self.get_mut().inner {
            Some(stream) => Pin::new(stream).poll_read(cx, buffer),
            None => Poll::Ready(Ok(())),
        }
    }
}
impl AsyncWrite for Stream {
    fn is_write_vectored(&self) -> bool {
        self.inner
            .as_ref()
            .is_some_and(AsyncWrite::is_write_vectored)
    }

    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        match &mut self.get_mut().inner {
            Some(stream) => Pin::new(stream).poll_write(cx, bytes),
            None => Poll::Ready(Err(closed())),
        }
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffers: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        match &mut self.get_mut().inner {
            Some(stream) => Pin::new(stream).poll_write_vectored(cx, buffers),
            None => Poll::Ready(Err(closed())),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match &mut self.get_mut().inner {
            Some(stream) => Pin::new(stream).poll_flush(cx),
            None => Poll::Ready(Err(closed())),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let inner = &mut self.get_mut().inner;

        if let Some(stream) = inner {
            ready!(Pin::new(stream).poll_flush(cx))?;

            // An idle stream only sends its FIN once it's dropped.
            inner.take();
        }

        Poll::Ready(Ok(()))
    }
}
