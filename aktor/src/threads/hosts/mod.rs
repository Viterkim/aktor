mod impls;

pub use impls::{enqueue, try_enqueue};

use super::*;
use crate::{ActorId, work::Pool};
use alloc::collections::VecDeque;

pub(crate) struct Host {
    pub pool: Pool,
    pub opening_since: crate::AktorInstant,
    app: WeakKill,
    sleeper: Sleeper,
    state: lock::Mutex<HostState>,
}

#[derive(Default)]
struct HostState {
    ready: bool,
    parked: bool,
    retiring: bool,
    abandoned: Option<crate::AktorInstant>,
    closed: bool,
    next: VecDeque<Arc<Job>>,
    running: BTreeMap<u32, Assignment>,
}

enum Assignment {
    Queued(Arc<Job>),
    Running(Option<Arc<Work>>, OnLost),
}
