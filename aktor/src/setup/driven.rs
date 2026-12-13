use super::*;
use crate::setup::arguments::LocalStart;
use crate::setup::intervals::{LocalInterval, LocalIntervals};
use crate::{
    AktorJob,
    local::{self, AktorLocalRequest, clock::AktorGroupClock, hooks::CallHooks},
    message::LocalFuture,
    operation::AktorOperation,
};

use core::ops::AsyncFnOnce;
#[cfg(feature = "embassy")]
use kind::EmbassyLocal;

#[cfg(feature = "embassy")]
impl<S: 'static, Args: 'static, Start, End, EM: 'static, E, X, Before, After> Member
    for AktorConfigured<S, AktorStart<Start, Args>, EmbassyLocal, End, (EM, E), Before, After>
where
    Before: crate::setup::closures::EachHook<<EmbassyLocal as crate::setup::AktorMode>::Each<S>>,
    After: crate::setup::closures::EachHook<<EmbassyLocal as crate::setup::AktorMode>::Each<S>>,
    Start: LocalStart<Args, Output = Result<S, X>> + 'static,
    X: Into<(E, String)> + 'static,
    E: 'static,
    End: crate::setup::closures::AktorEndCall<S, EM> + 'static,
    End::Error: 'static,
{
    type Inputs = Args;

    type Dependency = Self::Handles;
    type Membership = crate::setup::AktorGroupMember;
    type Group = crate::embassy::AktorGroup;
    type Error = E;
    type Handles = crate::embassy::AktorEmbassy<S>;
    type Opened = ();
    type Pending = Self::Handles;
}

#[cfg(feature = "embassy")]
impl<S: 'static, Args: 'static, Start, End, EM: 'static, E, X, Before, After> Launch
    for AktorConfigured<S, AktorStart<Start, Args>, EmbassyLocal, End, (EM, E), Before, After>
where
    Before: crate::setup::closures::EachHook<<EmbassyLocal as crate::setup::AktorMode>::Each<S>>,
    After: crate::setup::closures::EachHook<<EmbassyLocal as crate::setup::AktorMode>::Each<S>>,
    Start: LocalStart<Args, Output = Result<S, X>> + 'static,
    X: Into<(E, String)> + 'static,
    E: 'static,
    End: crate::setup::closures::AktorEndCall<S, EM> + 'static,
    End::Error: 'static,
{
    actor_fields!();

    fn closed(
        _: GroupCreation,
        name: &str,
        group: &crate::embassy::AktorGroup,
    ) -> <Self as Member>::Handles {
        closed_handle(name, group)
    }

    fn launch(
        self,
        mut context: AktorStartContext<crate::embassy::AktorGroup>,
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
    E,
    X,
    Before,
    After,
> Member
    for AktorConfigured<S, AktorStart<Start, Args>, kind::Local<Clock>, End, (EM, E), Before, After>
where
    Before:
        crate::setup::closures::EachHook<<kind::Local<Clock> as crate::setup::AktorMode>::Each<S>>,
    After:
        crate::setup::closures::EachHook<<kind::Local<Clock> as crate::setup::AktorMode>::Each<S>>,
    Start: LocalStart<Args, Output = Result<S, X>> + 'static,
    X: Into<(E, String)> + 'static,
    E: 'static,
    End: crate::setup::closures::AktorEndCall<S, EM> + 'static,
    End::Error: 'static,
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

impl<
    S: 'static,
    Args: 'static,
    Start,
    Clock: AktorGroupClock,
    End,
    EM: 'static,
    E,
    X,
    Before,
    After,
> Launch
    for AktorConfigured<S, AktorStart<Start, Args>, kind::Local<Clock>, End, (EM, E), Before, After>
where
    Before:
        crate::setup::closures::EachHook<<kind::Local<Clock> as crate::setup::AktorMode>::Each<S>>,
    After:
        crate::setup::closures::EachHook<<kind::Local<Clock> as crate::setup::AktorMode>::Each<S>>,
    Start: LocalStart<Args, Output = Result<S, X>> + 'static,
    X: Into<(E, String)> + 'static,
    E: 'static,
    End: crate::setup::closures::AktorEndCall<S, EM> + 'static,
    End::Error: 'static,
{
    actor_fields!();

    fn closed(
        _: GroupCreation,
        name: &str,
        group: &local::AktorGroup<Clock>,
    ) -> <Self as Member>::Handles {
        closed_handle(name, group)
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

        launch_custom(this, context, |_| local::serve)
    }
}

pub fn closed_handle<S: 'static, Clock: AktorGroupClock>(
    name: &str,
    group: &local::AktorGroup<Clock>,
) -> local::AktorLocal<S, (), Clock> {
    group.closed_handle(name)
}

type CustomLaunch<S, Clock, E> = Result<
    group::Launched<local::AktorGroup<Clock>, local::AktorLocal<S, (), Clock>, E>,
    StartFailure<E>,
>;

pub fn launch_custom<
    S: 'static,
    Start,
    Kind,
    Clock: AktorGroupClock,
    Runner,
    RunnerOutput,
    RunnerError,
    End,
    CM,
    E,
>(
    setup: crate::setup::Prepared<S, Start, Kind, End, CM>,
    mut context: AktorStartContext<local::AktorGroup<Clock>>,
    runner: impl FnOnce(Kind) -> Runner,
) -> CustomLaunch<S, Clock, E>
where
    Kind: AktorMode<
            Each<S> = dyn FnMut(&mut S, AktorOperation),
            Interval<S> = dyn AktorIntervalLogic<S>,
        >,
    Start: AsyncFnOnce() -> Result<S, (E, String)> + 'static,
    E: 'static,
    End: crate::setup::closures::AktorEndCall<S, CM> + 'static,
    End::Error: 'static,
    Runner: for<'a> AsyncFnOnce(local::AktorInbox<'a, S>) -> RunnerOutput + 'static,
    RunnerOutput: crate::AktorJobOutput<RunnerError, Value = ()>,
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
        .spawn_with_custom::<_, End::Error, Kind, _, _, _, _, _>(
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
            LaunchError::new(match error {
                crate::message::AktorStateError::Closed => AktorStartReason::Stopping,
                crate::message::AktorStateError::ZeroCapacity
                | crate::message::AktorStateError::CapacityTooLarge => {
                    AktorStartReason::InvalidSetup(AktorSetupError::InvalidCapacity(capacity))
                }
                crate::message::AktorStateError::NotStarted => AktorStartReason::NotStarted,
            })
        });
    let handle = launched?;

    for interval in intervals {
        handle.spawn(schedule(interval, handle.clone()), AktorJob::DropAtStop);
    }

    let completion = handle.owner_completion();
    let kill = context.group.killswitch();
    let id = kill.actor_id();
    let ready: LocalFuture<'static, Result<(), StartFailure<E>>> = Box::pin(async move {
        if let Some(result) = initialized.await {
            return result;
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
    });

    Ok((handle, ready, alloc::vec![id]))
}

async fn schedule<S: 'static, Clock: AktorGroupClock>(
    interval: LocalInterval<S>,
    handle: local::AktorLocal<S, (), Clock>,
) {
    if handle.observe_ready().await.is_err() {
        return;
    }

    loop {
        Clock::wait(Clock::deadline(interval.every)).await;

        let callback = interval.callback.clone();
        let request = AktorLocalRequest::new(
            &handle,
            AktorOperation::INTERVAL,
            async move |state: &mut S, ()| {
                let Some(callback) = callback.upgrade() else {
                    return;
                };
                let work = callback.borrow_mut().take();

                if let Some(mut work) = work {
                    work.run(state).await;
                    *callback.borrow_mut() = Some(work);
                }
            },
            (),
        );

        if !request.run_interval().await {
            break;
        }
    }
}
