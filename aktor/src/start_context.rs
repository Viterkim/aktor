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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StartPoll {
    Running,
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

shows! {
    [G: AktorSetupGroup] AktorStartContext<G>;
}
