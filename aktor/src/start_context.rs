use crate::ActorId;
use crate::setup::group::AktorSetupGroup;

pub struct GroupCreation;

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Observer {
    Shutdown,
    Startup,
    RolledBack,
}

pub struct AktorStartContext<G: AktorSetupGroup> {
    pub group: G,
    pub caller: &'static core::panic::Location<'static>,
}

pub trait StartScope {
    fn begin_start(&self, permit: GroupCreation);
    fn commit_start(&mut self) -> bool;
    fn abandon_start(&self, permit: GroupCreation);
    fn accept_failure(&self) -> impl Future<Output = crate::AktorShutdownReport> + 'static;
}

#[derive(Clone)]
pub struct Registration<T> {
    pub member: (ActorId, T),
    root: Option<T>,
}

impl<T: Default> Registration<T> {
    pub fn new(id: ActorId) -> Self {
        Self {
            member: (id, T::default()),
            root: None,
        }
    }

    pub fn push(&mut self, id: ActorId) {
        let (_, previous) = core::mem::replace(&mut self.member, (id, T::default()));
        self.root.get_or_insert(previous);
    }

    pub fn receipts(&self) -> impl Iterator<Item = &T> {
        self.root.iter().chain(core::iter::once(&self.member.1))
    }
}

#[cfg(aktor_shared_group)]
pub trait Application {
    fn application(&self, _: crate::start_context::GroupCreation) -> crate::AktorKillSwitch;
}
