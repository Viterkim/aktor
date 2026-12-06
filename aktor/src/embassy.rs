use crate::local;
pub use crate::local::{AktorShutdownReport, LatestResults, LatestSender};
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

pub type Handle<S, Role = (), Member = crate::ActorId> =
    local::Handle<S, Role, local::clock::Embassy, Member>;
pub type Request<'a, S, O, Role = ()> = local::Request<'a, S, O, Role, local::clock::Embassy>;
pub type Reply<O> = local::Reply<O, local::clock::Embassy>;
