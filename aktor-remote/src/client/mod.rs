mod impls;
mod tries;

use crate::{
    AktorDeliveryOutcome, AktorRefusal, AktorRemoteCause, AktorRemoteRequest,
    connection::{AktorAddress, BufferedStream, IdleDataErr, Stream, idle},
    lock::Mutex,
    wire::{self, Message},
};
use aktor::{
    AktorOperation,
    dispatch::Transport,
    worker::{Codec, Operations},
};
pub use impls::AktorClientOptionsError;
use std::{fmt, marker::PhantomData, num::NonZeroUsize, sync::Arc, time::Duration};
use tokio::{
    runtime::{Handle, Id},
    sync::watch,
    time::{Instant, sleep, timeout},
};
pub use tries::FailedTries;

#[derive(Clone, Debug)]
pub struct AktorClientOptions {
    /// Time for queueing, reconnecting and waiting for the reply.
    pub timeout: Duration,
    pub retry_delay: Duration,
    pub max_frame: usize,
    pub compress: bool,
    /// Each idle connection takes one of the server's `max_connections`.
    pub max_idle: usize,
}

/// Handle for calling `#[aktor(remote)]` functions over Unix, TCP, or UDP.
pub struct AktorClient<S, Role = ()> {
    pub(crate) inner: Arc<Inner>,
    state: PhantomData<fn() -> (S, Role)>,
}

pub(crate) struct Inner {
    address: AktorAddress,
    pub options: AktorClientOptions,
    operations: Operations,
    pub frames: crate::wire::FrameReader,
    connection: Mutex<Connection>,
}

struct Connection {
    idle: Vec<Active>,
    next: u64,
}

pub(crate) struct Active {
    pub stream: BufferedStream,
    pub max_frame: usize,
    /// The socket only wakes up as long as this runtime runs.
    pub runtime: Id,
}

struct Exchange<'a> {
    client: &'a Inner,
    active: Option<Active>,
}
