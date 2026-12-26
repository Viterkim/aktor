use super::*;
use crate::setup::arguments::LocalStart;
use crate::setup::intervals::{AktorLocalInterval, RunsOn, timers};
use crate::{
    AktorAtStop, AktorStuck,
    local::{
        self,
        clock::AktorGroupClock,
        hooks::{CallHooks, Intervals, Turn},
    },
    operation::AktorOperation,
};

use core::ops::AsyncFnOnce;
#[cfg(feature = "embassy_cross_core")]
use kind::EmbassyCrossCore;
#[cfg(feature = "embassy")]
use kind::EmbassyLocal;
use kind::Local;

#[cfg(feature = "embassy")]
impl<S: 'static, Args: 'static, Start, End, EM: 'static, SM, X> Launch<crate::embassy::AktorGroup>
    for AktorConfigured<S, AktorStart<Start, Args>, EmbassyLocal, End, (EM, SM)>
where
    Start: LocalStart<Args, Output = Result<S, X>> + InitShape<X::Err> + 'static,
    X: AktorUserError<SM> + 'static,
    X::Err: 'static,
    End: crate::setup::closures::AktorEndCall<S, EM> + 'static,
    End::Err: 'static,
{
    type Inputs = Args;
    type Given = crate::embassy::AktorEmbassy<S>;
    type Err = X::Err;
    type Shape = <Start as InitShape<X::Err>>::Shape;
    type Ready = group::Starting<Self::Given, local::LocalReady>;

    actor_fields!(EmbassyLocal);

    fn launch(
        self,
        context: AktorStartContext<crate::embassy::AktorGroup>,
        inputs: Args,
    ) -> AktorLaunch<crate::embassy::AktorGroup, Self> {
        let this = pair_start!(self, inputs, local_call, EM, SM);

        launch_custom(this, context, |kind| (kind.stuck, local::every_call()))
    }
}

#[cfg(feature = "embassy_cross_core")]
impl<S: 'static, Args: 'static, Start, End, EM: 'static, SM, X> Launch<crate::embassy::AktorGroup>
    for AktorConfigured<S, AktorStart<Start, Args>, EmbassyCrossCore, End, (EM, SM)>
where
    Start: LocalStart<Args, Output = Result<S, X>> + InitShape<X::Err> + 'static,
    X: AktorUserError<SM> + 'static,
    X::Err: 'static,
    End: crate::setup::closures::AktorEndCall<S, EM> + 'static,
    End::Err: 'static,
{
    type Inputs = Args;
    type Given = crate::AktorCrossCore<S>;
    type Err = X::Err;
    type Shape = <Start as InitShape<X::Err>>::Shape;
    type Ready = group::Starting<Self::Given, local::LocalReady>;

    actor_fields!(EmbassyCrossCore);

    fn launch(
        self,
        mut context: AktorStartContext<crate::embassy::AktorGroup>,
        inputs: Args,
    ) -> AktorLaunch<crate::embassy::AktorGroup, Self> {
        let setup = pair_start!(self, inputs, local_call, EM, SM);
        let (handle, owner) =
            local::cross_core_channel(setup.capacity, &context.group, &setup.name);
        let steps = local::Steps::new(setup.start, setup.end, local::every_call());
        let actor = (setup.name, EmbassyCrossCore::EXECUTION, setup.kind.stuck);
        let hooks = setup.hooks;

        let ticks = hooks
            .intervals
            .into_iter()
            .map(|tick| tick.run.on_owner(tick.every))
            .collect();
        let hooks = CallHooks {
            before_each: hooks.before_each,
            after_each: hooks.after_each,
            turn: hooks
                .turn
                .map(|run| Turn::new(run, local::clock::Embassy::wait_until)),
            intervals: Intervals::OnOwner(ticks),
        };

        let (_, ready) = context
            .group
            .spawn_owner(actor, owner, hooks.untyped(), steps)?;
        Ok(group::Starting::new(handle, ready))
    }
}

impl<S: 'static, Args: 'static, Start, Clock: AktorGroupClock, End, EM: 'static, SM, X>
    Launch<local::AktorGroup<Clock>>
    for AktorConfigured<S, AktorStart<Start, Args>, Local, End, (EM, SM)>
where
    Start: LocalStart<Args, Output = Result<S, X>> + InitShape<X::Err> + 'static,
    X: AktorUserError<SM> + 'static,
    X::Err: 'static,
    End: crate::setup::closures::AktorEndCall<S, EM> + 'static,
    End::Err: 'static,
{
    type Inputs = Args;
    type Given = local::AktorLocal<S>;
    type Err = X::Err;
    type Shape = <Start as InitShape<X::Err>>::Shape;
    type Ready = group::Starting<Self::Given, local::LocalReady>;

    actor_fields!(Local);

    fn launch(
        self,
        context: AktorStartContext<local::AktorGroup<Clock>>,
        inputs: Args,
    ) -> AktorLaunch<local::AktorGroup<Clock>, Self> {
        let this = pair_start!(self, inputs, local_call, EM, SM);

        launch_custom(this, context, |kind| (kind.stuck, local::every_call()))
    }
}

type CustomLaunch<S> =
    Result<group::Starting<local::AktorLocal<S>, local::LocalReady>, StartFailure>;

pub fn launch_custom<S: 'static, Start, Kind, Clock: AktorGroupClock, End, CM: 'static, E>(
    setup: crate::AktorConfigured<S, Start, Kind, End, CM>,
    mut context: AktorStartContext<local::AktorGroup<Clock>>,
    runner: impl FnOnce(Kind) -> (AktorStuck, local::RunnerStep),
) -> CustomLaunch<S>
where
    Kind: AktorMode<
            Each<S> = dyn FnMut(&mut S, AktorOperation),
            Interval<S> = dyn AktorLocalInterval<S>,
        >,
    Start: AsyncFnOnce() -> Result<S, (E, String)> + 'static,
    E: 'static,
    End: crate::setup::closures::AktorEndCall<S, CM> + 'static,
    End::Err: 'static,
{
    let (stuck, runner) = runner(setup.kind);
    let (handle, owner) = local::channel(setup.capacity, context.group.producer());
    let steps = local::Steps::new(setup.start, setup.end, runner);
    let actor = (setup.name, Kind::EXECUTION, stuck);
    let AktorHooks {
        intervals,
        before_each,
        after_each,
        turn,
    } = setup.hooks;

    let on = RunsOn::Owner(|every| Clock::wait(Clock::deadline(every)));
    let (callbacks, timers) = timers(intervals, on);
    let hooks = CallHooks {
        before_each,
        after_each,
        turn: turn.map(|run| {
            Turn::new(
                run,
                #[cfg(aktor_instant)]
                Clock::wait_until,
            )
        }),
        intervals: Intervals::Tasks(callbacks),
    };

    let (id, ready) = context
        .group
        .spawn_owner(actor, owner, hooks.untyped(), steps)?;
    let handle = handle.with_membership::<S, (), _>(id);

    for timer in timers {
        handle.spawn(timer(&handle), AktorAtStop::CanBeCut);
    }

    Ok(group::Starting::new(handle, ready))
}
