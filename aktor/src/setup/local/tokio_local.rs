use super::{closed_local_handle, launch_local, readiness};
use crate::setup::arguments::LocalStart;
use crate::setup::{Member, group::Launch};
use crate::start_context::GroupCreation;
use crate::{
    AktorNew,
    local::{self, Handle},
    setup::{AktorLaunch, AktorStartContext, AktorStartReason, InvalidMember, kind::TokioLocal},
};
use er::*;

impl<'a, S, Args: 'static, Start, End, EM: 'static, E, X, Before, After> Member
    for AktorNew<S, crate::AktorStart<Start, Args>, TokioLocal<'a>, End, (EM, E), Before, After>
where
    Before: crate::setup::closures::EachHook<<TokioLocal<'a> as crate::setup::AktorMode>::Each<S>>,
    After: crate::setup::closures::EachHook<<TokioLocal<'a> as crate::setup::AktorMode>::Each<S>>,
    S: 'static,
    Start: LocalStart<Args, Output = Result<S, X>> + 'static,
    X: Into<(E, String)> + 'static,
    E: Send + 'static,
    End: crate::setup::closures::AktorEndCall<S, EM> + 'static,
    End::Error: 'static,
{
    type Inputs = Args;

    type Dependency = Self::Handles;
    type Membership = crate::setup::AktorGroupMember;
    type Group = crate::AktorGroup;
    type Error = E;
    type Handles = Handle<S, (), local::clock::Tokio, End::Error>;
    type Opened = ();
    type Pending = Self::Handles;
}

impl<'a, S, Args: 'static, Start, End, EM: 'static, E, X, Before, After> Launch
    for AktorNew<S, crate::AktorStart<Start, Args>, TokioLocal<'a>, End, (EM, E), Before, After>
where
    Before: crate::setup::closures::EachHook<<TokioLocal<'a> as crate::setup::AktorMode>::Each<S>>,
    After: crate::setup::closures::EachHook<<TokioLocal<'a> as crate::setup::AktorMode>::Each<S>>,
    S: 'static,
    Start: LocalStart<Args, Output = Result<S, X>> + 'static,
    X: Into<(E, String)> + 'static,
    E: Send + 'static,
    End: crate::setup::closures::AktorEndCall<S, EM> + 'static,
    End::Error: 'static,
{
    fn validate(&self, _: GroupCreation) -> Result<(), InvalidMember<'_>> {
        crate::setup::impls::validate_fields(&self.name, self.capacity, &self.hooks.intervals)
    }

    fn needs_tokio_group(&self, _: GroupCreation) -> bool {
        true
    }

    fn actor_name(&self, _: GroupCreation) -> &str {
        &self.name
    }

    fn dependency(
        _: GroupCreation,
        pending: &<Self as Member>::Pending,
    ) -> <Self as Member>::Dependency {
        pending.clone()
    }

    fn opened(
        _: GroupCreation,
        handle: <Self as Member>::Pending,
    ) -> crate::setup::group::OpenResult<Self> {
        Ok((handle, ()))
    }

    fn begin(
        &self,
        _: GroupCreation,
        group: &mut crate::AktorGroup,
    ) -> ErResult<(), AktorStartReason> {
        group.start().er_with(|error| error.start_reason())
    }

    fn closed(
        _: GroupCreation,
        name: &str,
        group: &crate::AktorGroup,
    ) -> <Self as Member>::Handles {
        closed_local_handle(name, group, crate::AktorExecution::TokioLocal)
    }

    fn launch(
        self,
        mut context: AktorStartContext<crate::AktorGroup>,
        inputs: Args,
    ) -> AktorLaunch<Self> {
        let id = context.group.killswitch().actor_id();
        let this = pair_start!(
            self,
            inputs,
            context,
            local_call,
            crate::setup::impls::pair_start,
            EM
        );

        let executor = this.kind.executor;
        let spawn = move |future| {
            executor.spawn_local(future);
        };

        let completion = crate::group::shutdown::wait_rollback(&context.group.killswitch());
        let (handle, ready) = launch_local(this, context, spawn, |duration| {
            Box::pin(::tokio::time::sleep(duration))
        })?;

        Ok((
            handle,
            Box::pin(readiness(ready, completion)),
            alloc::vec![id],
        ))
    }
}
