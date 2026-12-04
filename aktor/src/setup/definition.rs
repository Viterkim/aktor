use super::{Member, group::Launch};
#[cfg(aktor_shared_group)]
use crate::AktorGroup;
#[cfg(aktor_shared_group)]
use core::convert::Infallible;

/// Return a native actor setup from a helper as `impl AktorDefinition<Handle, InitErr>`.
#[cfg(all(
    any(feature = "tokio", feature = "std_thread"),
    not(target_family = "wasm")
))]
pub trait AktorDefinition<Handle, E = Infallible, Args = (), O = (), Path = ()>:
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
#[cfg(all(
    any(feature = "tokio", feature = "std_thread"),
    not(target_family = "wasm")
))]
impl<T, Handle, E, Args, O, Path> AktorDefinition<Handle, E, Args, O, Path> for T where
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
pub trait LocalDefinition<
    Handle,
    #[cfg(aktor_shared_group)] E = Infallible,
    #[cfg(not(aktor_shared_group))] E,
    #[cfg(aktor_shared_group)] Group = AktorGroup,
    #[cfg(not(aktor_shared_group))] Group,
    Args = (),
    O = (),
    Path = (),
>:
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
impl<T, Handle, E, Group, Args, O, Path> LocalDefinition<Handle, E, Group, Args, O, Path> for T where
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

/// Return a browser actor setup from a helper.
#[cfg(all(
    any(feature = "browser_local", feature = "wasm_browser_workers"),
    target_family = "wasm",
    target_os = "unknown"
))]
pub trait AktorDefinition<Handle, E = Infallible, Args = (), O = (), Path = ()>:
    LocalDefinition<Handle, E, AktorGroup, Args, O, Path>
{
}
#[cfg(all(
    any(feature = "browser_local", feature = "wasm_browser_workers"),
    target_family = "wasm",
    target_os = "unknown"
))]
impl<T, Handle, E, Args, O, Path> AktorDefinition<Handle, E, Args, O, Path> for T where
    T: LocalDefinition<Handle, E, AktorGroup, Args, O, Path>
{
}
