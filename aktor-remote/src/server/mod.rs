pub mod framing;

mod answer;
mod bind;
mod failures;
mod impls;
mod latest;
mod listener;
mod service;
mod sessions;

use crate::{
    AktorDeliveryOutcome, AktorRefusal, AktorRemoteCause, WireFailure,
    connection::{
        AktorAddress, AktorListenAddress, AktorPeer, BufferedStream, IdleDataErr, Stream,
    },
    wire::{self, Message},
};
use aktor::{
    Aktor, AktorAtStop, AktorIfItEnds, AktorOperation, aktor_spawn, aktor_stopping,
    listener::{Caught, Handle, Panicked, panic_report},
    message::call_async,
    worker::AktorRegistry,
};
use er::*;
pub use failures::{AktorClientFailure, ClientFailures, Failures, ServerError, ServerFailure};
pub use impls::{AktorListenError, listen};
#[cfg(test)]
pub use impls::{Endpoint, open};
use listener::{AcceptStreamErr, Listener};
use service::Service;
use sessions::Claimed;
use std::{borrow::Cow, fmt, sync::Arc, time::Duration};
#[cfg(unix)]
use std::{
    fs::{File, TryLockError},
    os::unix::fs::{FileTypeExt, MetadataExt, OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
};
#[cfg(unix)]
use tokio::net::{UnixListener, UnixStream};
use tokio::{net::TcpListener, sync::watch, task::JoinSet, time::timeout};

pub struct AktorListenOptions<OnClientError: Fn((AktorClientFailure, String))> {
    /// Maximum frame size in bytes before compression, including the header.
    pub max_frame: usize,
    pub compress: bool,
    /// Includes idle connections.
    pub max_connections: core::num::NonZeroUsize,
    /// Time to read the client's handshake, finish a frame after its first byte or write a reply.
    /// Idle connections stay open except for ordinary uTP calls. The server closes those after 30 seconds.
    pub io_timeout: Duration,
    /// Reports client errors like a malformed request or a version mismatch.
    /// The app reports listener errors. When `accept` runs out of file descriptors or memory,
    /// the server calls `on_client_error`, records the failure in the app's report and retries.
    pub on_client_error: OnClientError,
}
impl<OnClientError: Fn((AktorClientFailure, String))> fmt::Debug
    for AktorListenOptions<OnClientError>
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AktorListenOptions")
            .field("max_frame", &self.max_frame)
            .field("compress", &self.compress)
            .field("max_connections", &self.max_connections)
            .field("io_timeout", &self.io_timeout)
            .finish_non_exhaustive()
    }
}

#[derive(Clone)]
pub struct Limits {
    pub max_frame: usize,
    pub compress: bool,
    pub max_connections: core::num::NonZeroUsize,
    pub io_timeout: Duration,
}

pub struct Listening<S, Role> {
    pub address: AktorAddress,
    listener: Listener,
    #[cfg(unix)]
    socket: Option<SocketPath>,
    handle: Handle<S, Role>,
    service: Arc<Service<S>>,
    options: Limits,
}

#[cfg(unix)]
struct SocketPath {
    path: Option<PathBuf>,
    device: u64,
    inode: u64,
    _lock: File,
}

fn preview(value: &str, limit: usize) -> Cow<'_, str> {
    if value.len() <= limit {
        return Cow::Borrowed(value);
    }

    let end = value.floor_char_boundary(limit);
    let mut prefix = value[..end].to_owned();
    prefix.push_str("...");
    Cow::Owned(prefix)
}
