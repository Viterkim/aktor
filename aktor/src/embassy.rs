use crate::local;
pub use crate::local::{AktorShutdownReport, LatestResults, LatestSender, OwnerError};
pub use crate::local::{Completion, Owner};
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

pub type Handle<S, Role = (), End = core::convert::Infallible, Member = crate::ActorId> =
    local::Handle<S, Role, local::clock::Embassy, End, Member>;
pub type WeakHandle<S, Role = (), End = core::convert::Infallible, Member = crate::ActorId> =
    local::WeakHandle<S, Role, local::clock::Embassy, End, Member>;
pub type Request<'a, S, O, Role = (), End = core::convert::Infallible> =
    local::Request<'a, S, O, Role, local::clock::Embassy, End>;
pub type Reply<O> = local::Reply<O, local::clock::Embassy>;
pub type Channel<S, E = core::convert::Infallible> = local::Channel<S, E, local::clock::Embassy>;
