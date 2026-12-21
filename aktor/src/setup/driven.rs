use super::*;
use crate::setup::arguments::LocalStart;
use crate::setup::intervals::{LocalInterval, LocalIntervals};
use crate::{
    AktorJob,
    local::{self, clock::AktorGroupClock, hooks::CallHooks},
    operation::AktorOperation,
};

use core::ops::AsyncFnOnce;
#[cfg(feature = "embassy")]
use kind::EmbassyLocal;
use kind::Local;

#[cfg(feature = "embassy")]
impl<S: 'static, Args: 'static, Start, End, EM: 'static, SM, X, Before, After>
    Launch<crate::embassy::AktorGroup>
    for AktorConfigured<S, AktorStart<Start, Args>, EmbassyLocal, End, (EM, SM), Before, After>
where
    Before: crate::setup::closures::EachHook<<EmbassyLocal as crate::setup::AktorMode>::Each<S>>,
    After: crate::setup::closures::EachHook<<EmbassyLocal as crate::setup::AktorMode>::Each<S>>,
    Start: LocalStart<Args, Output = Result<S, X>> + InitShape<X::Err> + 'static,
    X: AktorAppError<SM> + 'static,
    X::Err: 'static,
    End: crate::setup::closures::AktorEndCall<S, EM> + 'static,
    End::Err: 'static,
{
    type Inputs = Args;
    type Given = crate::embassy::AktorEmbassy<S>;
    type Err = X::Err;
    type Shape = <Start as InitShape<X::Err>>::Shape;
    type Ready = local::LocalReady<Self::Given, X::Err>;

    actor_fields!(EmbassyLocal);

    fn launch(
        self,
        context: AktorStartContext<crate::embassy::AktorGroup>,
        inputs: Args,
    ) -> AktorLaunch<crate::embassy::AktorGroup, Self> {
        let this = pair_start!(self, inputs, local_call, EM, SM);

        launch_custom(this, context, |_| local::serve)
    }
}

impl<
    S: 'static,
    Args: 'static,
    Start,
    Clock: AktorGroupClock,
    End,
    EM: 'static,
    SM,
    X,
    Before,
    After,
> Launch<local::AktorGroup<Clock>>
    for AktorConfigured<S, AktorStart<Start, Args>, Local, End, (EM, SM), Before, After>
where
    Before: crate::setup::closures::EachHook<<Local as crate::setup::AktorMode>::Each<S>>,
    After: crate::setup::closures::EachHook<<Local as crate::setup::AktorMode>::Each<S>>,
    Start: LocalStart<Args, Output = Result<S, X>> + InitShape<X::Err> + 'static,
    X: AktorAppError<SM> + 'static,
    X::Err: 'static,
    End: crate::setup::closures::AktorEndCall<S, EM> + 'static,
    End::Err: 'static,
{
    type Inputs = Args;
    type Given = local::AktorLocal<S>;
    type Err = X::Err;
    type Shape = <Start as InitShape<X::Err>>::Shape;
    type Ready = local::LocalReady<Self::Given, X::Err>;

    actor_fields!(Local);

    fn launch(
        self,
        context: AktorStartContext<local::AktorGroup<Clock>>,
        inputs: Args,
    ) -> AktorLaunch<local::AktorGroup<Clock>, Self> {
        let this = pair_start!(self, inputs, local_call, EM, SM);

        launch_custom(this, context, |_| local::serve)
    }
}

type CustomLaunch<S, E> = Result<local::LocalReady<local::AktorLocal<S>, E>, StartFailure<E>>;

pub fn launch_custom<
    S: 'static,
    Start,
    Kind,
    Clock: AktorGroupClock,
    Runner,
    RunnerOutput,
    RunnerForm,
    End,
    CM,
    E,
>(
    setup: crate::setup::Prepared<S, Start, Kind, End, CM>,
    mut context: AktorStartContext<local::AktorGroup<Clock>>,
    runner: impl FnOnce(Kind) -> Runner,
) -> CustomLaunch<S, E>
where
    Kind: AktorMode<
            Each<S> = dyn FnMut(&mut S, AktorOperation),
            Interval<S> = dyn AktorIntervalLogic<S>,
        >,
    Start: AsyncFnOnce() -> Result<S, (E, String)> + 'static,
    E: 'static,
    End: crate::setup::closures::AktorEndCall<S, CM> + 'static,
    End::Err: 'static,
    Runner: for<'a> AsyncFnOnce(local::AktorInbox<'a, S>) -> RunnerOutput + 'static,
    RunnerOutput: crate::AktorJobOutput<RunnerForm, Value = ()>,
{
    let runner = runner(setup.kind);
    let capacity = setup.capacity;
    let start = setup.start;
    let end = setup.end;
    let AktorHooks {
        intervals,
        before_each,
        after_each,
    } = setup.hooks;

    let LocalIntervals {
        scheduled: intervals,
        retained,
    } = LocalIntervals::new(intervals);
    let (sent, initialized) = super::ready::channel();
    let kill = context.group.killswitch();
    let ready = super::ready::startup(
        move || kill.is_startup_aborted(),
        move |result| sent.send(result),
    );
    let startup_kill = context.group.killswitch();
    let startup_name = setup.name.clone();
    let launched = context
        .group
        .spawn_with_custom::<_, End::Err, Kind, _, _, _, _, _>(
            setup.name,
            capacity,
            async move || {
                let result = match start().await {
                    Ok(state) => Ok(state),
                    Err(error) => {
                        let mut failure = LaunchError::init(error);
                        let primary = startup_kill.startup_error(
                            startup_name,
                            Kind::EXECUTION,
                            failure.er_snapshot(),
                        );

                        failure.top.failure_id = Some(primary);
                        Err((failure, primary))
                    }
                };

                (result, ready)
            },
            async move |state| end.run_typed(state).await,
            CallHooks {
                before_each,
                after_each,
                intervals: retained,
            },
            runner,
        )
        .er_with(|error| {
            let invalid =
                AktorStartReason::InvalidSetup(AktorSetupError::InvalidCapacity(capacity));
            LaunchError::new(match error {
                crate::message::AktorStateError::Closed => AktorStartReason::Stopping,
                crate::message::AktorStateError::ZeroCapacity => invalid,
                #[cfg(any(aktor_dedicated, feature = "bevy"))]
                crate::message::AktorStateError::CapacityTooLarge => invalid,
                crate::message::AktorStateError::NotStarted => AktorStartReason::NotStarted,
            })
        });
    let handle = launched?;

    for interval in intervals {
        handle.spawn(
            schedule::<_, Clock>(interval, handle.clone()),
            AktorJob::DropAtStop,
        );
    }

    let completion = handle.owner_completion();
    let kill = context.group.killswitch();

    Ok(Box::pin(async move {
        if let Some(result) = initialized.await {
            return result.map(|()| handle);
        }
        if let Some(failure) = kill.driver_loss() {
            return Err(failure);
        }

        let failure = match completion.observe().await {
            Err((error, report)) => er_new!(
                LaunchError::new(
                    if matches!(*error.cause, crate::local::OwnerError::Cancelled) {
                        AktorStartReason::Stopping
                    } else {
                        AktorStartReason::Init
                    }
                ),
                error.cause.without_data().er_save("owner", report)
            ),
            Ok(()) => er_new!(
                LaunchError::new(AktorStartReason::Stopping),
                LocalSetupErr::Stopped
            ),
        };
        Err(failure)
    }))
}

async fn schedule<S: 'static, Clock: AktorGroupClock>(
    interval: LocalInterval<S>,
    handle: local::AktorLocal<S>,
) {
    if handle.observe_ready().await.is_err() {
        return;
    }

    loop {
        Clock::wait(Clock::deadline(interval.every)).await;

        if !interval.tick(&handle).await {
            break;
        }
    }
}
