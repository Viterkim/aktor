use super::*;

/// Bind a role to an actor when registering it.
/// Tag one of two earlier members with the same handle type so a later `start` can tell them apart.
pub struct AktorRole<A, R> {
    pub actor: A,
    pub role: R,
}

pub trait Bind<R> {
    type Handle;
    fn bind(self) -> Self::Handle;
}

impl<A: Member, R> Member for AktorRole<A, R>
where
    A::Handles: Bind<R>,
    A::Dependency: Bind<R>,
{
    type Inputs = A::Inputs;

    type Dependency = <A::Dependency as Bind<R>>::Handle;
    type Membership = A::Membership;
    type Group = A::Group;
    type Error = A::Error;
    type Handles = <A::Handles as Bind<R>>::Handle;
    type Opened = A::Opened;
    type Pending = A::Pending;
}

impl<Path, A: Launch<Path>, R> Launch<Path> for AktorRole<A, R>
where
    A::Handles: Bind<R>,
    A::Dependency: Bind<R>,
{
    fn validate(&self, _: GroupCreation) -> Result<(), InvalidMember<'_>> {
        self.actor.validate(GroupCreation)
    }

    fn needs_tokio_group(&self, _: GroupCreation) -> bool {
        self.actor.needs_tokio_group(GroupCreation)
    }

    fn actor_name(&self, _: GroupCreation) -> &str {
        self.actor.actor_name(GroupCreation)
    }

    fn dependency(
        _: GroupCreation,
        pending: &<Self as Member>::Pending,
    ) -> <Self as Member>::Dependency {
        A::dependency(GroupCreation, pending).bind()
    }

    fn opened(
        _: GroupCreation,
        pending: <Self as Member>::Pending,
    ) -> crate::setup::group::OpenResult<Self> {
        let (handle, value) = A::opened(GroupCreation, pending)?;
        Ok((handle.bind(), value))
    }

    fn begin(&self, _: GroupCreation, group: &mut A::Group) -> ErResult<(), AktorStartReason> {
        A::begin(&self.actor, GroupCreation, group)
    }

    fn closed(_: GroupCreation, name: &str, group: &A::Group) -> <Self as Member>::Pending {
        A::closed(GroupCreation, name, group)
    }

    fn launch(self, context: AktorStartContext<A::Group>, inputs: A::Inputs) -> AktorLaunch<Self> {
        let (handle, ready, owners) = A::launch(self.actor, context, inputs)?;
        drop(self.role);
        Ok((handle, ready, owners))
    }
}

#[cfg(all(
    any(feature = "tokio", feature = "std_thread"),
    not(target_family = "wasm")
))]
impl<S: 'static, R> Bind<R> for crate::Aktor<S> {
    type Handle = crate::Aktor<S, R>;

    fn bind(self) -> Self::Handle {
        self.bind_role()
    }
}

#[cfg(any(all(feature = "tokio", not(target_family = "wasm")), feature = "bevy"))]
impl<S: 'static, R> Bind<R> for crate::AktorTask<S> {
    type Handle = crate::AktorTask<S, R>;

    fn bind(self) -> Self::Handle {
        self.bind_role()
    }
}

#[cfg(feature = "local")]
impl<S, Clock, R, End> Bind<R> for crate::local::Handle<S, (), Clock, End> {
    type Handle = crate::local::Handle<S, R, Clock, End>;

    fn bind(self) -> Self::Handle {
        self.bind_role()
    }
}

#[cfg(any(
    feature = "embassy_cross_core",
    all(
        feature = "wasm_threads",
        target_family = "wasm",
        target_feature = "atomics"
    )
))]
impl<S, R> Bind<R> for crate::cross_core::Handle<S> {
    type Handle = crate::cross_core::Handle<S, R>;

    fn bind(self) -> Self::Handle {
        self.bind_role()
    }
}
