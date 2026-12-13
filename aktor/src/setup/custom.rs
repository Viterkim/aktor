use super::*;
use crate::setup::arguments::LocalStart;
use crate::{
    AktorInbox, AktorJobOutput,
    local::{self, clock::AktorGroupClock},
};
use core::ops::AsyncFnOnce;

impl<S, Args, Start, Clock, Runner, RO, RE, End, EM, E, X, Before, After> Member
    for AktorConfigured<
        S,
        AktorStart<Start, Args>,
        kind::Custom<Clock, Runner>,
        End,
        (EM, E, RE),
        Before,
        After,
    >
where
    S: 'static,
    Args: 'static,
    EM: 'static,
    Before: crate::setup::closures::EachHook<
            <kind::Custom<Clock, Runner> as crate::setup::AktorMode>::Each<S>,
        >,
    After: crate::setup::closures::EachHook<
            <kind::Custom<Clock, Runner> as crate::setup::AktorMode>::Each<S>,
        >,
    Clock: AktorGroupClock,
    Start: LocalStart<Args, Output = Result<S, X>> + 'static,
    X: Into<(E, String)> + 'static,
    E: 'static,
    End: crate::setup::closures::AktorEndCall<S, EM> + 'static,
    End::Error: 'static,
    Runner: for<'a> AsyncFnOnce(AktorInbox<'a, S>) -> RO + 'static,
    RO: AktorJobOutput<RE, Value = ()>,
{
    type Inputs = Args;

    type Dependency = Self::Handles;
    type Membership = crate::setup::AktorGroupMember;
    type Group = local::AktorGroup<Clock>;
    type Error = E;
    type Handles = local::AktorLocal<S, (), Clock>;
    type Opened = ();
    type Pending = Self::Handles;
}

impl<S, Args, Start, Clock, Runner, RO, RE, End, EM, E, X, Before, After> Launch
    for AktorConfigured<
        S,
        AktorStart<Start, Args>,
        kind::Custom<Clock, Runner>,
        End,
        (EM, E, RE),
        Before,
        After,
    >
where
    S: 'static,
    Args: 'static,
    EM: 'static,
    Before: crate::setup::closures::EachHook<
            <kind::Custom<Clock, Runner> as crate::setup::AktorMode>::Each<S>,
        >,
    After: crate::setup::closures::EachHook<
            <kind::Custom<Clock, Runner> as crate::setup::AktorMode>::Each<S>,
        >,
    Clock: AktorGroupClock,
    Start: LocalStart<Args, Output = Result<S, X>> + 'static,
    X: Into<(E, String)> + 'static,
    E: 'static,
    End: crate::setup::closures::AktorEndCall<S, EM> + 'static,
    End::Error: 'static,
    Runner: for<'a> AsyncFnOnce(AktorInbox<'a, S>) -> RO + 'static,
    RO: AktorJobOutput<RE, Value = ()>,
{
    actor_fields!();

    fn closed(
        _: GroupCreation,
        name: &str,
        group: &local::AktorGroup<Clock>,
    ) -> <Self as Member>::Handles {
        super::driven::closed_handle(name, group)
    }

    fn launch(
        self,
        mut context: AktorStartContext<local::AktorGroup<Clock>>,
        inputs: Args,
    ) -> AktorLaunch<Self> {
        let this = pair_start!(
            self,
            inputs,
            context,
            local_call,
            crate::setup::impls::pair_start,
            EM
        );

        super::driven::launch_custom(this, context, |kind| kind.runner)
    }
}
