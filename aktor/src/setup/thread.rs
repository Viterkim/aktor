use super::closures::AktorEndCall;
use super::*;
use crate::setup::arguments::LocalStart;
use crate::{
    Aktor, message,
    operation::Operation,
    operation::hooks::CallHooks,
    owner::{self, Launched},
    serve::{self, Started},
};
use parking_lot::Mutex;
use std::{ops::AsyncFnOnce, sync::Arc};

#[cfg(feature = "tokio")]
use super::kind::TokioThread;

#[cfg(feature = "tokio")]
impl<S, Args: 'static + Send, Start, End, EM: 'static, E, X, Before, After> Member
    for AktorNew<S, AktorStart<Start, Args>, TokioThread, End, (EM, E), Before, After>
where
    Before: crate::setup::closures::EachHook<<TokioThread as crate::setup::AktorMode>::Each<S>>,
    After: crate::setup::closures::EachHook<<TokioThread as crate::setup::AktorMode>::Each<S>>,
    S: 'static,
    End: AktorEndCall<S, EM> + Send + 'static,
    End::Error: Send + Sync + 'static,
    Start: LocalStart<Args, Output = Result<S, X>> + Send + 'static,
    X: Into<(E, String)> + 'static,
    E: Send + 'static,
{
    type Inputs = Args;

    type Dependency = Self::Handles;
    type Membership = crate::setup::AktorGroupMember;
    type Group = crate::AktorGroup;
    type Error = E;
    type Handles = Aktor<S>;
    type Opened = ();
    type Pending = Self::Handles;
}

#[cfg(feature = "tokio")]
impl<S, Args: 'static + Send, Start, End, EM: 'static, E, X, Before, After> Launch
    for AktorNew<S, AktorStart<Start, Args>, TokioThread, End, (EM, E), Before, After>
where
    Before: crate::setup::closures::EachHook<<TokioThread as crate::setup::AktorMode>::Each<S>>,
    After: crate::setup::closures::EachHook<<TokioThread as crate::setup::AktorMode>::Each<S>>,
    S: 'static,
    End: AktorEndCall<S, EM> + Send + 'static,
    End::Error: Send + Sync + 'static,
    Start: LocalStart<Args, Output = Result<S, X>> + Send + 'static,
    X: Into<(E, String)> + 'static,
    E: Send + 'static,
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
        Aktor::closed_handle(name, group.killswitch())
    }

    fn launch(
        self,
        mut context: AktorStartContext<crate::AktorGroup>,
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

        launch_thread(
            this.kind.0,
            this,
            context,
            crate::owner::ThreadBackend::Tokio,
        )
    }
}
#[cfg(feature = "std_thread")]
impl<S, Args: 'static + Send, Start, End, EM: 'static, E, X, Before, After> Member
    for AktorNew<S, AktorStart<Start, Args>, kind::StdThread, End, (EM, E), Before, After>
where
    Before: crate::setup::closures::EachHook<<kind::StdThread as crate::setup::AktorMode>::Each<S>>,
    After: crate::setup::closures::EachHook<<kind::StdThread as crate::setup::AktorMode>::Each<S>>,
    S: 'static,
    End: AktorEndCall<S, EM> + Send + 'static,
    End::Error: Send + Sync + 'static,
    Start: LocalStart<Args, Output = Result<S, X>> + Send + 'static,
    X: Into<(E, String)> + 'static,
    E: Send + 'static,
{
    type Inputs = Args;

    type Dependency = Self::Handles;
    type Membership = crate::setup::AktorGroupMember;
    type Group = crate::AktorGroup;
    type Error = E;
    type Handles = Aktor<S>;
    type Opened = ();
    type Pending = Self::Handles;
}

#[cfg(feature = "std_thread")]
impl<S, Args: 'static + Send, Start, End, EM: 'static, E, X, Before, After> Launch
    for AktorNew<S, AktorStart<Start, Args>, kind::StdThread, End, (EM, E), Before, After>
where
    Before: crate::setup::closures::EachHook<<kind::StdThread as crate::setup::AktorMode>::Each<S>>,
    After: crate::setup::closures::EachHook<<kind::StdThread as crate::setup::AktorMode>::Each<S>>,
    S: 'static,
    End: AktorEndCall<S, EM> + Send + 'static,
    End::Error: Send + Sync + 'static,
    Start: LocalStart<Args, Output = Result<S, X>> + Send + 'static,
    X: Into<(E, String)> + 'static,
    E: Send + 'static,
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
        group: &mut crate::AktorGroup,
    ) -> ErResult<(), AktorStartReason> {
        group.start_standard().er_with(|error| error.start_reason())
    }

    fn closed(
        _: GroupCreation,
        name: &str,
        group: &crate::AktorGroup,
    ) -> <Self as Member>::Handles {
        Aktor::closed_handle(name, group.killswitch())
    }

    fn launch(
        self,
        mut context: AktorStartContext<crate::AktorGroup>,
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

        launch_thread(this.kind.0, this, context, crate::owner::ThreadBackend::Std)
    }
}

type ThreadLaunch<S, E> = Result<group::Launched<crate::AktorGroup, Aktor<S>, E>, StartFailure<E>>;

#[derive(Er)]
enum ThreadSetupErr {
    Cut,
    ObserverGone,
}
fn launch_thread<S, Start, Kind, End, CM, E>(
    stuck: crate::AktorStuck,
    setup: crate::setup::Prepared<S, Start, Kind, End, CM>,
    mut context: AktorStartContext<crate::AktorGroup>,
    backend: crate::owner::ThreadBackend,
) -> ThreadLaunch<S, E>
where
    S: 'static,
    Kind: AktorMode<
            Each<S> = dyn FnMut(&mut S, Operation) + Send,
            Interval<S> = dyn AktorIntervalLogic<S> + Send,
        >,
    End: AktorEndCall<S, CM> + Send + 'static,
    End::Error: Send + Sync + 'static,
    Start: AsyncFnOnce() -> Result<S, (E, String)> + Send + 'static,
    E: Send + 'static,
{
    let AktorNew {
        name,
        start,
        end,
        hooks,
        capacity,
        ..
    } = setup;
    let AktorHooks {
        intervals,
        before_each,
        after_each,
    } = hooks;

    let hooks = CallHooks {
        before_each,
        after_each,
    };
    let intervals = intervals
        .into_iter()
        .map(|interval| {
            let run = Arc::new(Mutex::new(Some(interval.run)));

            serve::Interval {
                every: interval.every,
                message: Box::new(move |due: serve::Due| {
                    let run = run.clone();

                    message::detached(INTERVAL, async move |state: &mut S, ()| {
                        let _due = due;
                        let work = run.lock().take();

                        if let Some(mut work) = work {
                            work.run(state).await;
                            *run.lock() = Some(work);
                        }
                    })
                })
                    as Box<dyn FnMut(serve::Due) -> message::Message<S> + Send>,
            }
        })
        .collect();

    let launched = owner::launch(
        &mut context.group,
        owner::ThreadSetup {
            name: name.clone(),
            capacity,
            backend,
            stuck,
            hooks,
            intervals,
        },
        async move || start().await,
        move |state| end.run(state),
    )
    .er_with(|error| LaunchError::new(error.reason));
    let Launched { actor, started } = launched?;

    let id = context.group.killswitch().actor_id();
    let group = context.group;
    let ready = Box::pin(async move {
        let completion = crate::group::shutdown::wait_rollback(&group.killswitch());
        let mut started = started;
        let result = tokio::select! {
            biased;
            result = &mut started => result.er(ThreadSetupErr::observer_gone),
            _ = completion => started.try_recv().er(ThreadSetupErr::observer_gone),
        };

        let failure = match result {
            Ok(Ok(Started::Ready)) => return Ok(()),
            Ok(Ok(Started::Init(failure))) => failure,
            Ok(Ok(Started::Cut)) => er_new!(
                LaunchError::new(AktorStartReason::Stopping),
                ThreadSetupErr::Cut
            ),
            Ok(Err(error)) => {
                er_new!(LaunchError::new(AktorStartReason::OwnerGone), error)
            }
            Err(error) => {
                let kill = group.killswitch();
                let error = error.er_share();
                let reason = if kill.is_stopping() {
                    AktorStartReason::Stopping
                } else {
                    kill.fail_startup(
                        er_new!(
                            crate::AktorFailureSource::Actor {
                                id: (),
                                name,
                                kind: Kind::EXECUTION,
                                phase: crate::AktorPhase::Start,
                            },
                            error.clone()
                        )
                        .into(),
                    );
                    AktorStartReason::OwnerGone
                };

                er_new!(LaunchError::new(reason), error)
            }
        };

        Err(failure)
    });

    Ok((actor, ready, alloc::vec![id]))
}

const INTERVAL: Operation = Operation::INTERVAL;
