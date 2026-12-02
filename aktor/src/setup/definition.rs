use super::{Member, group::Launch};
use crate::AktorGroup;
use core::convert::Infallible;

/// Return a native actor setup from a helper as `impl AktorDefinition<Handle, InitErr>`.
#[cfg(not(target_family = "wasm"))]
pub trait AktorDefinition<Handle, E = Infallible, O = (), Args = (), Path = ()>:
    Member<
        Inputs = Args,
        Membership: crate::setup::MainMembers,
        Group = AktorGroup,
        Handles = Handle,
        Dependency = Handle,
        Opened = O,
        Error = E,
        Pending: Send,
    > + Launch<Path>
    + Send
{
}
#[cfg(not(target_family = "wasm"))]
impl<T, Handle, E, O, Args, Path> AktorDefinition<Handle, E, O, Args, Path> for T where
    T: Member<
            Inputs = Args,
            Membership: crate::setup::MainMembers,
            Group = AktorGroup,
            Handles = Handle,
            Dependency = Handle,
            Opened = O,
            Error = E,
            Pending: Send,
        > + Launch<Path>
        + Send
{
}

/// Return a setup that runs on a local executor.
#[cfg(feature = "local")]
pub trait LocalDefinition<Handle, E = Infallible, Group = AktorGroup, O = (), Args = (), Path = ()>:
    Member<
        Inputs = Args,
        Membership: crate::setup::MainMembers,
        Group = Group,
        Handles = Handle,
        Dependency = Handle,
        Opened = O,
        Error = E,
    > + Launch<Path>
{
}
#[cfg(feature = "local")]
impl<T, Handle, E, Group, O, Args, Path> LocalDefinition<Handle, E, Group, O, Args, Path> for T where
    T: Member<
            Inputs = Args,
            Membership: crate::setup::MainMembers,
            Group = Group,
            Handles = Handle,
            Dependency = Handle,
            Opened = O,
            Error = E,
        > + Launch<Path>
{
}

/// Return a browser actor setup with its opened value.
#[cfg(target_family = "wasm")]
pub trait AktorDefinition<Handle, E = Infallible, O = (), Args = (), Path = ()>:
    LocalDefinition<Handle, E, AktorGroup, O, Args, Path>
{
}
#[cfg(target_family = "wasm")]
impl<T, Handle, E, O, Args, Path> AktorDefinition<Handle, E, O, Args, Path> for T where
    T: LocalDefinition<Handle, E, AktorGroup, O, Args, Path>
{
}
