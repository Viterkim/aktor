use super::*;
use crate::setup::arguments::CallStart;
use crate::{AktorTask, task};
use kind::TokioTask;

impl<S, Args: 'static + Send, Start, Fut, End, EM: 'static, E, X, Before, After> Member
    for AktorNew<S, AktorStart<Start, Args>, TokioTask, End, (EM, E), Before, After>
where
    Before: crate::setup::closures::EachHook<<TokioTask as crate::setup::AktorMode>::Each<S>>,
    After: crate::setup::closures::EachHook<<TokioTask as crate::setup::AktorMode>::Each<S>>,
    S: Send + 'static,
    Start: CallStart<Args, Future = Fut> + Send + 'static,
    Fut: Future<Output = Result<S, X>> + Send + 'static,
    X: Into<(E, String)> + Send + 'static,
    E: Send + 'static,
    End: crate::setup::closures::AktorSendEnd<S, EM>,
{
    type Inputs = Args;

    type Dependency = Self::Handles;
    type Membership = crate::setup::AktorGroupMember;
    type Group = crate::AktorGroup;
    type Error = E;
    type Handles = AktorTask<S>;
    type Opened = ();
    type Pending = Self::Handles;
}

impl<S, Args: 'static + Send, Start, Fut, End, EM: 'static, E, X, Before, After> Launch
    for AktorNew<S, AktorStart<Start, Args>, TokioTask, End, (EM, E), Before, After>
where
    Before: crate::setup::closures::EachHook<<TokioTask as crate::setup::AktorMode>::Each<S>>,
    After: crate::setup::closures::EachHook<<TokioTask as crate::setup::AktorMode>::Each<S>>,
    S: Send + 'static,
    Start: CallStart<Args, Future = Fut> + Send + 'static,
    Fut: Future<Output = Result<S, X>> + Send + 'static,
    X: Into<(E, String)> + Send + 'static,
    E: Send + 'static,
    End: crate::setup::closures::AktorSendEnd<S, EM>,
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
        AktorTask::closed_handle(name, group.killswitch())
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
            call,
            crate::setup::impls::pair_start_fn,
            EM
        );

        let (handle, started) = task::start_sync(this, &mut context.group)?;
        let ready = task::ready(started, context.group);

        Ok((handle, ready, alloc::vec![id]))
    }
}
