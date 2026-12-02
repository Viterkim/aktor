use super::*;
use crate::setup::arguments::LocalStart;
use crate::setup::intervals::{LocalInterval, LocalIntervals};
use crate::{
    local::{self, Request, clock::AktorGroupClock, hooks::CallHooks},
    message::LocalFuture,
    operation::Operation,
};

use core::{future::poll_fn, ops::AsyncFnOnce, task::Poll};
#[cfg(feature = "embassy")]
use kind::EmbassyLocal;

#[cfg(feature = "embassy")]
impl<S: 'static, Args: 'static, Start, End, EM: 'static, E, X, Before, After> Member
    for AktorNew<S, AktorStart<Start, Args>, EmbassyLocal, End, (EM, E), Before, After>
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
    type Handles = crate::embassy::Handle<S, (), End::Error>;
    type Opened = ();
    type Pending = Self::Handles;
}

#[cfg(feature = "embassy")]
impl<S: 'static, Args: 'static, Start, End, EM: 'static, E, X, Before, After> Launch
    for AktorNew<S, AktorStart<Start, Args>, EmbassyLocal, End, (EM, E), Before, After>
where
    Before: crate::setup::closures::EachHook<<EmbassyLocal as crate::setup::AktorMode>::Each<S>>,
    After: crate::setup::closures::EachHook<<EmbassyLocal as crate::setup::AktorMode>::Each<S>>,
    Start: LocalStart<Args, Output = Result<S, X>> + 'static,
    X: Into<(E, String)> + 'static,
    E: 'static,
    End: crate::setup::closures::AktorEndCall<S, EM> + 'static,
    End::Error: 'static,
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
        group: &mut crate::embassy::AktorGroup,
    ) -> ErResult<(), AktorStartReason> {
        group.spawn_driver(self.kind.spawn.clone())
    }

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

        let spawn = this.kind.spawn.clone();

        launch_custom(
            this,
            context,
            move |future| spawn(future),
            local::serve_on::<local::clock::Embassy, _>,
        )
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
> Member for AktorNew<S, AktorStart<Start, Args>, kind::Local<Clock>, End, (EM, E), Before, After>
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
    type Handles = local::Handle<S, (), Clock, End::Error>;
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
> Launch for AktorNew<S, AktorStart<Start, Args>, kind::Local<Clock>, End, (EM, E), Before, After>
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

        let spawn = this.kind.spawn.clone();

        launch_custom(
            this,
            context,
            move |future| spawn(future),
            local::serve_on::<Clock, _>,
        )
    }
}

/// A handle whose actor never launched, calls on it find it closed.
pub fn closed_handle<S: 'static, Clock: AktorGroupClock, End>(
    name: &str,
    group: &local::AktorGroup<Clock>,
) -> local::Handle<S, (), Clock, End> {
    group.closed_handle(name)
}

type CustomLaunch<S, Clock, E, End> = Result<
    group::Launched<local::AktorGroup<Clock>, local::Handle<S, (), Clock, End>, E>,
    StartFailure<E>,
>;

pub fn launch_custom<S: 'static, Start, Kind, Clock: AktorGroupClock, Runner, End, CM, E>(
    setup: crate::setup::Prepared<S, Start, Kind, End, CM>,
    mut context: AktorStartContext<local::AktorGroup<Clock>>,
    spawn: impl Fn(LocalFuture<'static, ()>) -> ErResult<(), crate::setup::kind::SpawnErr>,
    runner: Runner,
) -> CustomLaunch<S, Clock, E, End::Error>
where
    Kind:
        AktorMode<Each<S> = dyn FnMut(&mut S, Operation), Interval<S> = dyn AktorIntervalLogic<S>>,
    Start: AsyncFnOnce() -> Result<S, (E, String)> + 'static,
    E: 'static,
    End: crate::setup::closures::AktorEndCall<S, CM> + 'static,
    End::Error: 'static,
    Runner: for<'a> AsyncFnOnce(local::AktorInbox<'a, S>) -> Result<(), (local::RunnerError, String)>
        + 'static,
{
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
    let name = setup.name.clone();
    let startup_name = name.clone();
    let launched = context
        .group
        .spawn_with_custom::<_, End::Error, Kind, _, _, _>(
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
        if let Err(report) = spawn(schedule(interval, handle.clone())) {
            let failure = er_new!(AktorStartReason::SpawnFailed, report);
            return Err(validation_error(
                &context.group,
                &name,
                Kind::EXECUTION,
                failure,
            ));
        }
    }

    let completion = handle.completion();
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
                error.without_data().er_save("owner", report)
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

async fn while_running<S, Clock: AktorGroupClock, F: Future, End>(
    handle: &local::Handle<S, (), Clock, End>,
    future: F,
) -> Option<F::Output> {
    let mut closing = Box::pin(handle.wait_closing());
    let mut future = Box::pin(future);

    poll_fn(|cx| {
        if closing.as_mut().poll(cx).is_ready() {
            Poll::Ready(None)
        } else {
            future.as_mut().poll(cx).map(Some)
        }
    })
    .await
}

fn schedule<S: 'static, Clock: AktorGroupClock, End: 'static>(
    interval: LocalInterval<S>,
    handle: local::Handle<S, (), Clock, End>,
) -> LocalFuture<'static, ()> {
    let callback = interval.callback;

    Box::pin(async move {
        if while_running(&handle, handle.observe_ready())
            .await
            .is_none_or(|result| result.is_err())
        {
            return;
        }

        loop {
            let deadline = Clock::deadline(interval.every);

            if while_running(&handle, Clock::wait(deadline))
                .await
                .is_none()
            {
                break;
            }

            let callback = callback.clone();
            let request = Request::new(
                &handle,
                Operation::INTERVAL,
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

            if while_running(&handle, request.run_interval()).await != Some(true) {
                break;
            }
        }
    })
}
