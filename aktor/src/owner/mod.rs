mod dispatch;
mod impls;
mod opaque_dispatch;
#[cfg(all(test, feature = "tokio"))]
mod tests;
mod thread;

pub(crate) use thread::{Launched, ThreadBackend, ThreadSetup, ThreadStarted, launch};

use crate::listener::{Dedicated, Handle};
use er::*;
use std::sync::Arc;
use tokio::sync::oneshot;

pub struct Aktor<S, Role = ()> {
    pub(crate) handle: Handle<S, Role>,
    kill: crate::AktorKillSwitch,
}

struct ThreadJoin {
    thread: Dedicated<()>,
    spawner: crate::executor::Spawner,
}
