use crate::lock::Mutex;
use dontfrag::UdpSocketExt;
use er::*;
use librqbit_dualstack_sockets::{BindOpts, PollSendToVectored, UdpSocket};
use socket2::SockRef;
use std::{
    future::{Future, pending},
    io,
    net::SocketAddr,
    sync::Once,
    task::{Context, Poll},
    time::Duration,
};
use tokio::time::{Instant, sleep_until};
use tracing::{debug, warn};
use utp::Transport;

const WSAEMSGSIZE: i32 = 10040;
const WINDOWS_LIBC_EMSGSIZE: i32 = 115;
const WSAENETRESET: i32 = 10052;
const WSAECONNRESET: i32 = 10054;

const ST_STATE: u8 = 2;
const ST_SYN: u8 = 4;
const FIRST_REPEAT: Duration = super::limit(1, 200);

static SMALL_BUFFER: Once = Once::new();

pub struct Packets {
    pub socket: UdpSocket,
    connecting: Mutex<Option<Syn>>,
}

// uTP sends its SYN once. A second `connect` would be another client for the server,
// but it ignores a copy of a packet it already has.
struct Syn {
    packet: Vec<u8>,
    server: SocketAddr,
    wait: Duration,
    repeat_at: Instant,
}

fn kind(packet: &[u8]) -> Option<u8> {
    packet.first().map(|byte| byte >> 4)
}

fn connection_id(packet: &[u8]) -> Option<&[u8]> {
    packet.get(2..4)
}

#[derive(Er)]
pub struct BindPacketsErr;
impl Packets {
    pub fn bind(address: SocketAddr, receive_buffer: usize) -> ErResult<Self, BindPacketsErr> {
        let options = BindOpts {
            request_dualstack: true,
            reuseport: false,
            device: None,
        };
        let socket = UdpSocket::bind_udp(address, options).er(())?;

        match address {
            SocketAddr::V4(_) => {
                if let Err(error) = socket.socket().set_dontfrag_v4(true) {
                    warn!("{address} may send fragmented packets: {error}");
                }
            }
            SocketAddr::V6(_) => {
                if let Err(error) = socket.socket().set_dontfrag_v6(true) {
                    debug!("{address} may send fragmented packets: {error}");
                }
            }
        }

        let buffer = SockRef::from(socket.socket());
        let resized = buffer
            .set_recv_buffer_size(receive_buffer)
            .and_then(|()| buffer.recv_buffer_size());
        match resized {
            Ok(size) if size >= receive_buffer => {}
            Ok(size) => {
                SMALL_BUFFER.call_once(|| {
                    warn!("{address} got {size} of {receive_buffer} receive buffer bytes");
                });
            }
            Err(error) => warn!("{address} kept its old receive buffer: {error}"),
        }

        Ok(Self {
            socket,
            connecting: Mutex::new(None),
        })
    }

    async fn unanswered(&self) {
        let repeat_at = self.connecting.lock().as_ref().map(|syn| syn.repeat_at);

        match repeat_at {
            Some(at) => sleep_until(at).await,
            None => pending().await,
        }
    }

    async fn repeat(&self) {
        let (packet, server) = {
            let mut connecting = self.connecting.lock();
            let Some(syn) = &mut *connecting else {
                return;
            };

            syn.wait *= 2;
            syn.repeat_at = Instant::now() + syn.wait;
            (syn.packet.clone(), syn.server)
        };

        if let Err(error) = self.socket.send_to(&packet, server).await {
            warn!("{server} didn't answer yet and we couldn't ask again: {error}");
        }
    }

    fn received(&self, packet: &[u8], from: SocketAddr) {
        let mut connecting = self.connecting.lock();

        // A full server says ST_RESET, and uTP doesn't take that for an answer either.
        connecting.take_if(|syn| {
            from == syn.server
                && kind(packet) == Some(ST_STATE)
                && connection_id(packet) == connection_id(&syn.packet)
        });
    }
}

impl Transport for Packets {
    async fn recv_from<'a>(&'a self, buffer: &'a mut [u8]) -> io::Result<(usize, SocketAddr)> {
        loop {
            let received = tokio::select! {
                received = self.socket.recv_from(buffer) => received,
                () = self.unanswered() => {
                    self.repeat().await;
                    continue;
                }
            };
            if let Ok((size, from)) = received {
                self.received(&buffer[..size], from);
            }

            let code = received.as_ref().err().and_then(io::Error::raw_os_error);

            // Windows fails the read when one peer's packet is too big or bounced,
            // and uTP closes every stream on a failed read.
            if !matches!(code, Some(WSAEMSGSIZE | WSAENETRESET | WSAECONNRESET)) {
                return received;
            }
        }
    }

    fn send_to<'a>(
        &'a self,
        bytes: &'a [u8],
        target: SocketAddr,
    ) -> impl Future<Output = io::Result<usize>> + Send + Sync + 'a {
        if kind(bytes) == Some(ST_SYN) {
            *self.connecting.lock() = Some(Syn {
                packet: bytes.into(),
                server: target,
                wait: FIRST_REPEAT,
                repeat_at: Instant::now() + FIRST_REPEAT,
            });
        }

        self.socket.send_to(bytes, target)
    }

    fn poll_send_to(
        &self,
        cx: &mut Context<'_>,
        bytes: &[u8],
        target: SocketAddr,
    ) -> Poll<io::Result<usize>> {
        self.socket.poll_send_to(cx, bytes, target)
    }

    fn bind_addr(&self) -> SocketAddr {
        self.socket.bind_addr()
    }
}
impl PollSendToVectored for Packets {
    fn poll_send_to_vectored(
        &self,
        cx: &mut Context<'_>,
        buffers: &[io::IoSlice<'_>],
        target: SocketAddr,
    ) -> Poll<io::Result<usize>> {
        self.socket
            .poll_send_to_vectored(cx, buffers, target)
            .map_err(|error| match error.raw_os_error() {
                // uTP only backs off from a too big MTU probe when it sees libc's EMSGSIZE.
                Some(WSAEMSGSIZE) => io::Error::from_raw_os_error(WINDOWS_LIBC_EMSGSIZE),
                _ => error,
            })
    }
}
