use super::*;
use crate::setup::arguments::LocalStart;
use crate::{
    AktorInbox,
    local::{self, clock::AktorGroupClock},
};
use core::ops::AsyncFnOnce;

impl<S: 'static, Args: 'static, Start, Clock, Runner, End, EM: 'static, E, X, Before, After> Member
    for AktorNew<
        S,
        AktorStart<Start, Args>,
        kind::Custom<Clock, Runner>,
        End,
        (EM, E),
        Before,
        After,
    >
where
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
    Runner: for<'a> AsyncFnOnce(AktorInbox<'a, S>) -> Result<(), (local::RunnerError, String)>
        + 'static,
{
    type Inputs = Args;

    type Dependency = Self::Handles;
    type Membership = crate::setup::AktorGroupMember;
    type Group = local::AktorGroup<Clock>;
    type Error = E;
    type Handles = local::Handle<S, (), Clock, End::Error>;
    type Opened = ();
    type Pending = Self::Handles;
}

impl<S: 'static, Args: 'static, Start, Clock, Runner, End, EM: 'static, E, X, Before, After> Launch
    for AktorNew<
        S,
        AktorStart<Start, Args>,
        kind::Custom<Clock, Runner>,
        End,
        (EM, E),
        Before,
        After,
    >
where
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
    Runner: for<'a> AsyncFnOnce(AktorInbox<'a, S>) -> Result<(), (local::RunnerError, String)>
        + 'static,
{
    fn validate(&self, _: GroupCreation) -> Result<(), InvalidMember<'_>> {
        crate::setup::impls::validate_fields(&self.name, self.capacity, &self.hooks.intervals)
    }

    fn needs_tokio_group(&self, _: GroupCreation) -> bool {
        false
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
        group: &mut local::AktorGroup<Clock>,
    ) -> ErResult<(), AktorStartReason> {
        group.spawn_driver(self.kind.spawn.clone())
    }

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

        let kind::Custom {
            spawn,
            runner,
            clock,
        } = this.kind;

        let setup = AktorNew {
            name: this.name,
            kind: kind::Custom {
                spawn: spawn.clone(),
                runner: (),
                clock,
            },
            start: this.start,
            end: this.end,
            hooks: AktorHooks {
                intervals: this
                    .hooks
                    .intervals
                    .into_iter()
                    .map(|interval| AktorInterval {
                        every: interval.every,
                        run: interval.run,
                    })
                    .collect(),
                before_each: this.hooks.before_each,
                after_each: this.hooks.after_each,
            },
            capacity: this.capacity,
        };

        super::driven::launch_custom(setup, context, move |future| spawn(future), runner)
    }
}
