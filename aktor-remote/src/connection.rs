use er::*;
use socket2::{SockRef, TcpKeepalive};
use std::{
    fmt,
    io::{self, Read},
    net::SocketAddr,
    pin::Pin,
    task::{Context, Poll, Waker},
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncWrite, BufReader, ReadBuf},
    net::TcpStream,
};

#[cfg(unix)]
use std::path::{Path, PathBuf};
#[cfg(unix)]
use tokio::net::UnixStream;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AktorAddress {
    #[cfg(unix)]
    Unix(PathBuf),
    Tcp(SocketAddr),
    Utp(SocketAddr),
}

#[cfg(feature = "server")]
#[derive(Clone, Debug)]
pub enum AktorListenAddress {
    #[cfg(unix)]
    Unix {
        path: PathBuf,
        /// The mode of both the socket and its lock file.
        permissions: u32,
    },
    /// No encryption or login. Anyone who can reach the port can call every `#[aktor(remote)]` function
    /// on the actor. For access over the internet bind to `127.0.0.1` and use SSH, or bind to your WireGuard address.
    Tcp(SocketAddr),
    /// Reliable, ordered delivery over UDP. Same access as `Tcp`.
    /// A client can reserve a connection slot with a spoofed address.
    Utp(SocketAddr),
}

/// The client's address, or its user and process IDs for a Unix socket.
/// `pid` is `None` when the OS doesn't provide it.
#[cfg(feature = "server")]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AktorPeer {
    #[cfg(unix)]
    Unix {
        pid: Option<i32>,
        uid: u32,
    },
    Tcp(SocketAddr),
    Utp(SocketAddr),
}

pub enum Stream {
    #[cfg(unix)]
    Unix(UnixStream),
    Tcp(TcpStream),
    Udp(crate::udp::Stream),
}

pub type BufferedStream = BufReader<Stream>;

pub fn configure(stream: &TcpStream) -> io::Result<()> {
    stream.set_nodelay(true)?;

    let keepalive = TcpKeepalive::new().with_time(Duration::from_secs(15));
    #[cfg(any(
        target_os = "linux",
        target_os = "android",
        target_vendor = "apple",
        target_os = "freebsd",
        target_os = "dragonfly",
        target_os = "netbsd",
        target_os = "illumos",
    ))]
    let keepalive = keepalive
        .with_interval(Duration::from_secs(5))
        .with_retries(3);

    let socket = SockRef::from(stream);

    // Keepalive doesn't cover unacknowledged replies. Linux can retry those for 15 minutes.
    #[cfg(any(target_os = "linux", target_os = "android"))]
    socket.set_tcp_user_timeout(Some(Duration::from_secs(30)))?;

    socket.set_tcp_keepalive(&keepalive)
}

impl fmt::Display for AktorAddress {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            #[cfg(unix)]
            Self::Unix(path) => write!(f, "{}", path.display()),
            Self::Tcp(address) => write!(f, "{address}"),
            Self::Utp(address) => write!(f, "utp://{address}"),
        }
    }
}
#[cfg(feature = "server")]
impl From<&AktorListenAddress> for AktorAddress {
    fn from(address: &AktorListenAddress) -> Self {
        match address {
            #[cfg(unix)]
            AktorListenAddress::Unix { path, .. } => Self::Unix(path.clone()),
            AktorListenAddress::Tcp(address) => Self::Tcp(*address),
            AktorListenAddress::Utp(address) => Self::Utp(*address),
        }
    }
}
#[cfg(unix)]
impl From<PathBuf> for AktorAddress {
    fn from(path: PathBuf) -> Self {
        Self::Unix(path)
    }
}
#[cfg(unix)]
impl From<&Path> for AktorAddress {
    fn from(path: &Path) -> Self {
        Self::Unix(path.to_owned())
    }
}
#[cfg(unix)]
impl From<&PathBuf> for AktorAddress {
    fn from(path: &PathBuf) -> Self {
        Self::Unix(path.clone())
    }
}
impl From<SocketAddr> for AktorAddress {
    fn from(address: SocketAddr) -> Self {
        Self::Tcp(address)
    }
}

pub fn spawn_drain(stream: impl AsyncRead + AsyncWrite + Unpin + Send + 'static, budget: Duration) {
    let Ok(runtime) = tokio::runtime::Handle::try_current() else {
        return;
    };

    runtime.spawn(async move {
        let _ = tokio::time::timeout(budget, drain(stream)).await;
    });
}

pub async fn drain(mut stream: impl AsyncRead + AsyncWrite + Unpin) -> io::Result<u64> {
    use tokio::io::AsyncWriteExt;

    stream.shutdown().await?;
    tokio::io::copy(&mut stream, &mut tokio::io::sink()).await
}

impl Stream {
    pub fn buffered(self) -> BufferedStream {
        BufReader::with_capacity(4 * 1024, self)
    }
}

#[derive(Er)]
pub struct IdleDataErr {
    pub received: Vec<u8>,
}
pub fn is_idle(stream: &mut BufferedStream) -> ErResult<bool, IdleDataErr> {
    let buffered = stream.buffer();
    if !buffered.is_empty() {
        er_bail!(&buffered[..buffered.len().min(16)]);
    }

    let mut byte = [0];
    let result = match stream.get_ref() {
        // Tokio's `try_read` can miss a disconnect if the runtime hasn't polled the socket.
        #[cfg(unix)]
        Stream::Unix(stream) => (&*SockRef::from(stream)).read(&mut byte),
        Stream::Tcp(stream) => (&*SockRef::from(stream)).read(&mut byte),
        Stream::Udp(stream) if stream.is_stale() => return Ok(false),
        Stream::Udp(_) => {
            let mut buffer = ReadBuf::new(&mut byte);
            let mut context = Context::from_waker(Waker::noop());

            return match Pin::new(stream).poll_read(&mut context, &mut buffer) {
                Poll::Pending => Ok(true),
                Poll::Ready(Err(_)) => Ok(false),
                Poll::Ready(Ok(())) if buffer.filled().is_empty() => Ok(false),
                Poll::Ready(Ok(())) => er_bail!(buffer.filled()),
            };
        }
    };

    match result {
        Err(error) if error.kind() == io::ErrorKind::WouldBlock => Ok(true),
        Err(_) | Ok(0) => Ok(false),
        Ok(_) => er_bail!(byte),
    }
}

impl AsyncRead for Stream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match self.get_mut() {
            #[cfg(unix)]
            Self::Unix(stream) => Pin::new(stream).poll_read(cx, buffer),
            Self::Tcp(stream) => Pin::new(stream).poll_read(cx, buffer),
            Self::Udp(stream) => Pin::new(stream).poll_read(cx, buffer),
        }
    }
}
impl AsyncWrite for Stream {
    fn is_write_vectored(&self) -> bool {
        match self {
            #[cfg(unix)]
            Self::Unix(stream) => stream.is_write_vectored(),
            Self::Tcp(stream) => stream.is_write_vectored(),
            Self::Udp(stream) => stream.is_write_vectored(),
        }
    }

    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            #[cfg(unix)]
            Self::Unix(stream) => Pin::new(stream).poll_write(cx, bytes),
            Self::Tcp(stream) => Pin::new(stream).poll_write(cx, bytes),
            Self::Udp(stream) => Pin::new(stream).poll_write(cx, bytes),
        }
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffers: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            #[cfg(unix)]
            Self::Unix(stream) => Pin::new(stream).poll_write_vectored(cx, buffers),
            Self::Tcp(stream) => Pin::new(stream).poll_write_vectored(cx, buffers),
            Self::Udp(stream) => Pin::new(stream).poll_write_vectored(cx, buffers),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            #[cfg(unix)]
            Self::Unix(stream) => Pin::new(stream).poll_flush(cx),
            Self::Tcp(stream) => Pin::new(stream).poll_flush(cx),
            Self::Udp(stream) => Pin::new(stream).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            #[cfg(unix)]
            Self::Unix(stream) => Pin::new(stream).poll_shutdown(cx),
            Self::Tcp(stream) => Pin::new(stream).poll_shutdown(cx),
            Self::Udp(stream) => Pin::new(stream).poll_shutdown(cx),
        }
    }
}
