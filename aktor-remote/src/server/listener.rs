use crate::{
    AktorPeer,
    connection::{Stream, configure},
    udp,
};
use er::*;
use std::io;
use tokio::net::TcpListener;
#[cfg(unix)]
use tokio::net::UnixListener;

#[cfg(windows)]
const WSAEMFILE: i32 = 10024;
#[cfg(windows)]
const WSAENOBUFS: i32 = 10055;

pub enum Listener {
    #[cfg(unix)]
    Unix(UnixListener),
    Tcp(TcpListener),
    Udp(udp::Socket),
}

impl Stream {
    pub fn is_half_open(&self) -> bool {
        match self {
            #[cfg(unix)]
            Self::Unix(_) => false,
            Self::Tcp(_) => false,
            Self::Udp(stream) => stream.is_half_open(),
        }
    }
}

#[derive(Er)]
pub enum AcceptStreamErr {
    Retry,
    Forbidden,
    Backoff,
    Fatal,
}
impl Listener {
    pub async fn accept(&self) -> ErResult<(Stream, AktorPeer), AcceptStreamErr> {
        match self {
            #[cfg(unix)]
            Self::Unix(listener) => {
                let (stream, _) = listener
                    .accept()
                    .await
                    .er_with(|error| self.accept_error(error))?;
                let process = stream.peer_cred().er(AcceptStreamErr::retry)?;
                let peer = AktorPeer::Unix {
                    pid: process.pid(),
                    uid: process.uid(),
                };

                Ok((Stream::Unix(stream), peer))
            }
            Self::Tcp(listener) => {
                let (stream, address) = listener
                    .accept()
                    .await
                    .er_with(|error| self.accept_error(error))?;
                configure(&stream).er(AcceptStreamErr::retry)?;

                Ok((Stream::Tcp(stream), AktorPeer::Tcp(address)))
            }
            Self::Udp(listener) => {
                let (stream, address) = listener.accept().await.er(AcceptStreamErr::fatal)?;
                Ok((Stream::Udp(stream), AktorPeer::Utp(address)))
            }
        }
    }

    fn accept_error(&self, error: &io::Error) -> AcceptStreamErr {
        use io::ErrorKind;
        #[cfg(unix)]
        use rustix::io::Errno;

        #[cfg(unix)]
        let errno = error.raw_os_error().map(Errno::from_raw_os_error);
        #[cfg(unix)]
        if matches!(
            errno,
            Some(Errno::MFILE | Errno::NFILE | Errno::NOMEM | Errno::NOBUFS)
        ) {
            return AcceptStreamErr::Backoff;
        }

        #[cfg(windows)]
        if matches!(error.raw_os_error(), Some(WSAEMFILE | WSAENOBUFS)) {
            return AcceptStreamErr::Backoff;
        }

        #[cfg(any(target_os = "linux", target_os = "android"))]
        if matches!(self, Self::Tcp(_)) {
            // On Linux accept() can return the network error of a connection that was still pending.
            if matches!(
                errno,
                Some(
                    Errno::PROTO
                        | Errno::NETDOWN
                        | Errno::NOPROTOOPT
                        | Errno::HOSTDOWN
                        | Errno::NONET
                        | Errno::HOSTUNREACH
                        | Errno::OPNOTSUPP
                        | Errno::NETUNREACH
                )
            ) {
                return AcceptStreamErr::Retry;
            }

            // A firewall refused this connection. A sandbox gives the same errno every time, so don't spin on it.
            if errno == Some(Errno::PERM) {
                return AcceptStreamErr::Forbidden;
            }
        }

        match error.kind() {
            ErrorKind::OutOfMemory => AcceptStreamErr::Backoff,
            ErrorKind::Interrupted
            | ErrorKind::WouldBlock
            | ErrorKind::ConnectionAborted
            | ErrorKind::ConnectionReset
            | ErrorKind::TimedOut => AcceptStreamErr::Retry,
            _ => AcceptStreamErr::Fatal,
        }
    }
}
