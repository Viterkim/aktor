use crate::ActorId;
use crate::setup::group::AktorSetupGroup;
use alloc::vec::Vec;

pub struct GroupCreation;

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Observer {
    Shutdown,
    Startup,
    RolledBack,
}

pub struct AktorStartContext<G: AktorSetupGroup> {
    pub group: G,
    pub prerequisites: Vec<ActorId>,
}

pub trait StartScope {
    fn begin_start(&self, permit: GroupCreation);
    fn commit_start(&mut self) -> bool;
    fn abandon_start(&self, permit: GroupCreation);
    fn accept_failure(&self, report: crate::AktorShutdownReport) -> crate::AktorShutdownReport;
}

#[derive(Clone)]
pub struct Registration<T> {
    pub member: (ActorId, T),
    pub parents: Vec<(ActorId, T)>,
}

impl<T: Default> Registration<T> {
    pub fn new(id: ActorId) -> Self {
        Self {
            member: (id, T::default()),
            parents: Vec::new(),
        }
    }

    pub fn push(&mut self, id: ActorId) {
        let previous = core::mem::replace(&mut self.member, (id, T::default()));
        self.parents.push(previous);
    }

    pub fn receipts(&self) -> impl Iterator<Item = &T> {
        self.parents
            .iter()
            .chain(core::iter::once(&self.member))
            .map(|(_, slot)| slot)
    }
}

#[cfg(any(
    all(
        any(feature = "tokio", feature = "std_thread"),
        not(target_family = "wasm")
    ),
    all(
        feature = "wasm_browser_workers",
        target_family = "wasm",
        target_os = "unknown"
    )
))]
pub trait Application {
    fn application(&self, _: crate::start_context::GroupCreation) -> crate::AktorKillSwitch;
}
