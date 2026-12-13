use crate::local;
pub use crate::local::{AktorLocalLatestResults, AktorLocalLatestSender, AktorShutdownReport};
use crate::setup::{Member, group::Launch};

pub type AktorGroup = local::AktorGroup<local::clock::Embassy>;

/// Return a sensor or other Embassy actor setup from a helper.
pub trait AktorDefinition<Handle, E = core::convert::Infallible, Args = (), O = (), Path = ()>:
    Member<
        Inputs = Args,
        Membership: crate::setup::MainMembers,
        Group = AktorGroup,
        Handles = Handle,
        Dependency = Handle,
        Opened = O,
        Error = E,
    > + Launch<Path>
{
}
impl<T, Handle, E, Args, O, Path> AktorDefinition<Handle, E, Args, O, Path> for T where
    T: Member<
            Inputs = Args,
            Membership: crate::setup::MainMembers,
            Group = AktorGroup,
            Handles = Handle,
            Dependency = Handle,
            Opened = O,
            Error = E,
        > + Launch<Path>
{
}

pub type AktorEmbassy<S, Role = (), Member = crate::ActorId> =
    local::AktorLocal<S, Role, local::clock::Embassy, Member>;
pub type AktorEmbassyRequest<'a, S, O, Role = ()> =
    local::AktorLocalRequest<'a, S, O, Role, local::clock::Embassy>;
pub type AktorEmbassyReply<O> = local::AktorLocalReply<O, local::clock::Embassy>;
