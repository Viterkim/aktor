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
    Aktor, AktorAtStop, AktorOperation, aktor_spawn, aktor_stopping,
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
    pub max_frame: usize,
    pub compress: bool,
    /// A client that's connected and quiet counts too. When they're all taken nobody else gets in.
    pub max_connections: core::num::NonZeroUsize,
    /// Time limit for handshakes, frames already started and reply writes.
    /// Quiet connections stay open. Only UDP closes one after 30 seconds without a call,
    /// the client's next call opens a new one.
    pub io_timeout: Duration,
    /// You'll see client errors here, like garbage or a wrong version.
    /// Socket errors go in the app's report. Being out of files or memory goes to both, the server keeps trying.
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
