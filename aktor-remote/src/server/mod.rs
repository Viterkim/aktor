mod answer;
mod bind;
mod failures;
mod impls;
mod latest;
mod service;
mod sessions;

use crate::{
    AktorDeliveryOutcome, Cause, Rejection, WireFailure,
    connection::{Address, BufferedStream, ListenAddress, Listener, Stream},
    wire::{self, Message},
};
use aktor::{
    Aktor, AktorJob, AktorOperation, aktor_spawn, aktor_stopping, listener::Handle,
    message::call_async, worker::Registry,
};
use er::*;
pub use failures::{Failures, ServerError, ServerFailure};
#[cfg(test)]
pub use impls::{Endpoint, open};
pub use impls::{ListenError, listen};
use service::Service;
use sessions::Claimed;
use std::{
    borrow::Cow,
    fs::File,
    os::unix::fs::{FileTypeExt, MetadataExt, OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::{
    net::{TcpListener, UnixListener, UnixStream},
    sync::watch,
    task::JoinSet,
    time::timeout,
};

pub struct ServerOptions<OnClientError: Fn(String)> {
    pub max_frame: usize,
    pub max_connections: core::num::NonZeroUsize,
    /// Time limit for handshakes, frames already started, reply writes and delivery confirmations.
    /// Quiet connections stay open.
    pub io_timeout: Duration,
    /// Gets the report when something goes wrong with one client, like garbage, a wrong version or a
    /// cast that couldn't run. The app's own report only has what goes wrong with the socket.
    pub on_client_error: OnClientError,
}

#[derive(Clone)]
pub struct Limits {
    pub max_frame: usize,
    pub max_connections: core::num::NonZeroUsize,
    pub io_timeout: Duration,
}

pub struct Listening<S, Role> {
    pub address: Address,
    listener: Listener,
    socket: Option<SocketPath>,
    handle: Handle<S, Role>,
    service: Arc<Service<S>>,
    options: Limits,
}

struct SocketPath {
    path: Option<PathBuf>,
    device: u64,
    inode: u64,
    _lock: File,
}

#[derive(Er)]
struct UnknownOperationErr {
    operation: String,
}

fn preview(value: &str) -> Cow<'_, str> {
    const LIMIT: usize = 128;
    if value.len() <= LIMIT {
        return Cow::Borrowed(value);
    }

    let end = value.floor_char_boundary(LIMIT);
    let mut prefix = value[..end].to_owned();
    prefix.push_str("...");
    Cow::Owned(prefix)
}
