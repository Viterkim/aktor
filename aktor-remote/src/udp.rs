#[cfg(feature = "server")]
mod listener;
mod packets;

#[cfg(feature = "server")]
pub use listener::{HALF_OPEN, HEARTBEAT, IDLE};

use er::*;
use packets::Packets;
use std::{
    io,
    net::SocketAddr,
    num::NonZeroUsize,
    pin::Pin,
    sync::{Arc, Weak},
    task::{Context, Poll, ready},
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncWrite, AsyncWriteExt, ReadBuf},
    runtime::Handle,
    time::{Instant, sleep, timeout},
};
use tokio_util::sync::CancellationToken;
use utp::{SocketOpts, UtpSocket, UtpSocketUdp, UtpStream};

const FLUSH_TIMEOUT: Duration = Duration::from_secs(5);
const FIN_TIMEOUT: Duration = Duration::from_secs(1);
const RECEIVE_WINDOW: usize = 1024 * 1024;

// Keep REUSE_TIMEOUT below IDLE so the client won't reuse a connection the server is closing.
const REUSE_TIMEOUT: Duration = limit(20, 700);
pub const INACTIVITY_TIMEOUT: Duration = limit(60, 2000);

const fn limit(seconds: u64, test_millis: u64) -> Duration {
    if cfg!(test) {
        Duration::from_millis(test_millis)
    } else {
        Duration::from_secs(seconds)
    }
}

pub trait Environment {
    type Environment;
}
impl<T, E> Environment for UtpSocket<T, E> {
    type Environment = E;
}

pub type PacketSocket = UtpSocket<Packets, <UtpSocketUdp as Environment>::Environment>;

pub struct Socket {
    pub socket: Arc<PacketSocket>,
    guard: Arc<SocketGuard>,
}

struct SocketGuard {
    socket: Weak<PacketSocket>,
    cancel: CancellationToken,
    runtime: Handle,
}
impl Drop for SocketGuard {
    fn drop(&mut self) {
        let cancel = self.cancel.clone().drop_guard();
        let socket = self.socket.clone();

        if socket.strong_count() <= DISPATCHER {
            return;
        }

        self.runtime.spawn(async move {
            wait_for_release(&socket, DISPATCHER, Some(FIN_TIMEOUT)).await;
            drop(cancel);
        });
    }
}

const DISPATCHER: usize = 1;

async fn wait_for_release(socket: &Weak<PacketSocket>, holders: usize, timeout: Option<Duration>) {
    let started = Instant::now();

    while socket.strong_count() > holders && timeout.is_none_or(|limit| started.elapsed() < limit) {
        sleep(Duration::from_millis(1)).await;
    }
}

pub struct Stream {
    inner: Option<UtpStream>,
    guard: Arc<SocketGuard>,
    last_read: Option<Instant>,
}
impl Stream {
    pub fn is_stale(&self) -> bool {
        self.last_read
            .is_none_or(|last_read| last_read.elapsed() > REUSE_TIMEOUT)
    }
}

#[derive(Er)]
pub enum BindUdpErr {
    Runtime,
    Capacity { capacity: usize },
    Bind,
}
impl Socket {
    pub fn bind(address: SocketAddr, capacity: usize) -> ErResult<Self, BindUdpErr> {
        let receive_buffer = capacity
            .checked_mul(RECEIVE_WINDOW * 10 / 8)
            .er(|| BindUdpErr::capacity(capacity))?;

        let runtime = Handle::try_current().er(BindUdpErr::runtime)?;
        let options = SocketOpts {
            disable_nagle: true,
            max_live_vsocks: NonZeroUsize::new(capacity),
            vsock_rx_bufsize_bytes: NonZeroUsize::new(RECEIVE_WINDOW),
            remote_inactivity_timeout: Some(INACTIVITY_TIMEOUT),
            ..Default::default()
        };
        let cancel = options.cancellation_token.clone();
        let packets = Packets::bind(address, receive_buffer).er(BindUdpErr::bind)?;
        let socket =
            UtpSocket::new_with_opts(packets, Default::default(), options).er(BindUdpErr::bind)?;

        let guard = SocketGuard {
            socket: Arc::downgrade(&socket),
            cancel,
            runtime,
        };

        Ok(Self {
            socket,
            guard: Arc::new(guard),
        })
    }

    fn wrap(&self, stream: UtpStream, last_read: Option<Instant>) -> Stream {
        Stream {
            inner: Some(stream),
            guard: self.guard.clone(),
            last_read,
        }
    }
}

#[derive(Er)]
pub struct ConnectUdpErr;
impl Stream {
    // One socket per client connection to avoid the uTP stream limit.
    pub async fn connect(server: SocketAddr) -> ErResult<Self, ConnectUdpErr> {
        let any = match server {
            SocketAddr::V4(_) => SocketAddr::from(([0, 0, 0, 0], 0)),
            SocketAddr::V6(_) => SocketAddr::from(([0_u16; 8], 0)),
        };
        let socket = Socket::bind(any, 1).er(())?;
        let stream = socket.socket.connect(server).await.er(())?;

        Ok(socket.wrap(stream, Some(Instant::now())))
    }
}

impl Drop for Stream {
    fn drop(&mut self) {
        let Some(mut stream) = self.inner.take() else {
            return;
        };

        let guard = self.guard.clone();
        self.guard.runtime.spawn(async move {
            let _ = timeout(FLUSH_TIMEOUT, stream.flush()).await;

            drop(stream);
            drop(guard);
        });
    }
}

impl AsyncRead for Stream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        let Some(stream) = &mut this.inner else {
            return Poll::Ready(Ok(()));
        };

        let filled = buffer.filled().len();
        let read = Pin::new(stream).poll_read(cx, buffer);
        if buffer.filled().len() > filled {
            this.last_read = Some(Instant::now());
        }
        read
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
            None => Poll::Ready(Err(io::ErrorKind::NotConnected.into())),
        }
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffers: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        match &mut self.get_mut().inner {
            Some(stream) => Pin::new(stream).poll_write_vectored(cx, buffers),
            None => Poll::Ready(Err(io::ErrorKind::NotConnected.into())),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match &mut self.get_mut().inner {
            Some(stream) => Pin::new(stream).poll_flush(cx),
            None => Poll::Ready(Err(io::ErrorKind::NotConnected.into())),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let inner = &mut self.get_mut().inner;

        if let Some(stream) = inner {
            ready!(Pin::new(stream).poll_flush(cx))?;

            // uTP only sends FIN for an idle stream when we drop the stream.
            inner.take();
        }

        Poll::Ready(Ok(()))
    }
}
