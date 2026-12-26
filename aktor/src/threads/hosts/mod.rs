mod impls;

pub use impls::{join, share};

use super::*;
use alloc::collections::VecDeque;

pub(crate) struct Host {
    app: WeakKill,
    sleeper: Sleeper,
    desk: lock::Mutex<HostDesk>,
}

#[derive(Default)]
struct HostDesk {
    /// Until its worker is there only the page gives it tasks.
    up: bool,
    /// Something broke on this worker. It leaves when it's empty, and until then it only gets a task when every
    /// worker is broken.
    retires: bool,
    gone: bool,
    next: VecDeque<Arc<Job>>,
    running: BTreeMap<u32, Taken>,
}

enum Taken {
    /// Its first poll didn't come yet. When the worker traps before that, the job can still go to another one.
    Starts(Arc<Job>),
    Runs(Tell),
}
