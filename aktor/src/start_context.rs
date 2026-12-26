use crate::ActorId;
use crate::setup::group::AktorSetupGroup;

#[derive(Debug)]
pub struct GroupCreation;

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Observer {
    Shutdown,
    Startup,
    RolledBack,
}

#[derive(Clone, Copy, Debug)]
pub enum StartPoll {
    Running,
    Between,
    Gone,
}

pub struct AktorStartContext<G: AktorSetupGroup> {
    pub group: G,
    pub caller: &'static core::panic::Location<'static>,
}

pub trait StartScope {
    fn begin_start(&self, permit: GroupCreation);
    fn commit_start(&mut self) -> bool;
    fn abandon_start(&self, permit: GroupCreation);
    fn accept_failure(&self) -> impl Future<Output = crate::CloseRecord> + 'static;
}

#[derive(Clone, Copy)]
pub(crate) struct Member {
    pub id: ActorId,
    pub root: Option<ActorId>,
}
impl Member {
    pub fn new(id: ActorId) -> Self {
        Self { id, root: None }
    }
}

#[cfg(aktor_shared_group)]
pub trait Application {
    fn application(&self, _: crate::start_context::GroupCreation) -> crate::AktorKillSwitch;
}
#[cfg(aktor_shared_group)]
impl<T: Application + ?Sized> Application for &T {
    fn application(&self, permit: GroupCreation) -> crate::AktorKillSwitch {
        (**self).application(permit)
    }
}

shows! {
    [G: AktorSetupGroup] AktorStartContext<G>;
}
