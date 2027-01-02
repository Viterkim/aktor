mod impls;
mod tries;

use crate::{
    AktorDeliveryOutcome, AktorRefusal, AktorRemoteCause, AktorRemoteRequest,
    connection::{AktorAddress, BufferedStream, IdleDataErr, Stream, is_idle},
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
pub use tries::FailedAttempts;

#[derive(Clone, Debug)]
pub struct AktorClientOptions {
    /// Time limit per attempt, including connection setup, queueing and the reply.
    pub timeout: Duration,
    pub retry_delay: Duration,
    /// Maximum frame size in bytes before compression, including the header.
    pub max_frame: usize,
    pub compress: bool,
    /// Each idle connection reserves a server slot. Use 0 to disconnect between calls.
    pub max_idle: usize,
}

/// A handle to a remote actor. Pass `&client` in place of the local handle
/// when calling a `#[aktor(remote)]` function.
pub struct AktorClient<S, Role = ()> {
    pub(crate) inner: Arc<Inner>,
    state: PhantomData<fn() -> (S, Role)>,
}

pub(crate) struct Inner {
    address: AktorAddress,
    pub options: AktorClientOptions,
    operations: Operations,
    pub frames: wire::FrameReader,
    pool: Mutex<Pool>,
}

struct Pool {
    idle: Vec<Active>,
    next_id: u64,
}

pub(crate) struct Active {
    pub stream: BufferedStream,
    pub max_frame: usize,
    pub runtime: Id,
}

struct Exchange<'a> {
    client: &'a Inner,
    active: Option<Active>,
}
