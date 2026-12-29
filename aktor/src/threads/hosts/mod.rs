mod impls;

pub use impls::{enqueue, try_enqueue};

use super::*;
use alloc::collections::VecDeque;

pub(crate) struct Host {
    app: WeakKill,
    sleeper: Sleeper,
    state: lock::Mutex<HostState>,
}

#[derive(Default)]
struct HostState {
    ready: bool,
    retiring: bool,
    closed: bool,
    next: VecDeque<Arc<Job>>,
    running: BTreeMap<u32, Assignment>,
}

enum Assignment {
    Queued(Arc<Job>),
    Running(OnLost),
}
