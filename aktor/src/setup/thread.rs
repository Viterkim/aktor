use super::closures::AktorEndCall;
use super::*;
use crate::setup::arguments::LocalStart;
use crate::{
    Aktor, message,
    operation::AktorOperation,
    operation::hooks::CallHooks,
    owner::{self, Launched, ThreadStarted},
    owner_tasks::JobOwner,
    serve::{self, Started},
};
use parking_lot::Mutex;
use std::{ops::AsyncFnOnce, sync::Arc};
use tokio::sync::oneshot;

#[cfg(feature = "tokio")]
use super::kind::TokioThread;
use crate::AktorFailureInput;

#[cfg(feature = "tokio")]
impl<S, Args: 'static + Send, Start, End, EM: 'static, E, X, Before, After> Member
    for AktorConfigured<S, AktorStart<Start, Args>, TokioThread, End, (EM, E), Before, After>
where
    Before: crate::setup::closures::EachHook<<TokioThread as crate::setup::AktorMode>::Each<S>>,
    After: crate::setup::closures::EachHook<<TokioThread as crate::setup::AktorMode>::Each<S>>,
    S: 'static,
    End: AktorEndCall<S, EM> + Send + 'static,
    End::Error: 'static,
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
    for AktorConfigured<S, AktorStart<Start, Args>, TokioThread, End, (EM, E), Before, After>
where
    Before: crate::setup::closures::EachHook<<TokioThread as crate::setup::AktorMode>::Each<S>>,
    After: crate::setup::closures::EachHook<<TokioThread as crate::setup::AktorMode>::Each<S>>,
    S: 'static,
    End: AktorEndCall<S, EM> + Send + 'static,
    End::Error: 'static,
    Start: LocalStart<Args, Output = Result<S, X>> + Send + 'static,
    X: Into<(E, String)> + 'static,
    E: Send + 'static,
{
    actor_fields!();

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
    for AktorConfigured<S, AktorStart<Start, Args>, kind::StdThread, End, (EM, E), Before, After>
where
    Before: crate::setup::closures::EachHook<<kind::StdThread as crate::setup::AktorMode>::Each<S>>,
    After: crate::setup::closures::EachHook<<kind::StdThread as crate::setup::AktorMode>::Each<S>>,
    S: 'static,
    End: AktorEndCall<S, EM> + Send + 'static,
    End::Error: 'static,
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
    for AktorConfigured<S, AktorStart<Start, Args>, kind::StdThread, End, (EM, E), Before, After>
where
    Before: crate::setup::closures::EachHook<<kind::StdThread as crate::setup::AktorMode>::Each<S>>,
    After: crate::setup::closures::EachHook<<kind::StdThread as crate::setup::AktorMode>::Each<S>>,
    S: 'static,
    End: AktorEndCall<S, EM> + Send + 'static,
    End::Error: 'static,
    Start: LocalStart<Args, Output = Result<S, X>> + Send + 'static,
    X: Into<(E, String)> + 'static,
    E: Send + 'static,
{
    actor_fields!();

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

fn launch_thread<S, Start, Kind, End, CM, E>(
    stuck: crate::AktorStuck,
    setup: crate::setup::Prepared<S, Start, Kind, End, CM>,
    mut context: AktorStartContext<crate::AktorGroup>,
    backend: crate::owner::ThreadBackend,
) -> ThreadLaunch<S, E>
where
    S: 'static,
    Kind: AktorMode<
            Each<S> = dyn FnMut(&mut S, AktorOperation) + Send,
            Interval<S> = dyn AktorIntervalLogic<S> + Send,
        >,
    End: AktorEndCall<S, CM> + Send + 'static,
    End::Error: 'static,
    Start: AsyncFnOnce() -> Result<S, (E, String)> + Send + 'static,
    E: Send + 'static,
{
    let AktorConfigured {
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
        .map(|interval| thread_interval(interval.every, interval.run))
        .collect();

    let launched = owner::launch(
        &mut context.group,
        owner::ThreadSetup {
            name,
            capacity,
            backend,
            stuck,
            hooks,
            intervals,
        },
        start,
        move |state| end.run(state),
    )
    .er_with(|error| LaunchError::new(error.reason));
    let Launched {
        actor,
        owner,
        started,
    } = launched?;

    let id = owner.kill.actor_id();
    Ok((actor, Box::pin(ready(owner, started)), alloc::vec![id]))
}

fn thread_interval<S: 'static>(
    every: Duration,
    run: Box<dyn AktorIntervalLogic<S> + Send>,
) -> serve::Interval<message::Message<S>> {
    let run = Arc::new(Mutex::new(Some(run)));

    serve::Interval {
        every,
        message: Box::new(move |due| {
            let run = run.clone();

            message::detached(AktorOperation::INTERVAL, async move |state: &mut S, ()| {
                let _due = due;
                let work = run.lock().take();

                if let Some(mut work) = work {
                    work.run(state).await;
                    *run.lock() = Some(work);
                }
            })
        }),
    }
}

#[derive(Er)]
enum ThreadSetupErr {
    Cut,
    ObserverGone,
}
async fn ready<E: Send + 'static>(
    owner: Arc<JobOwner>,
    mut started: oneshot::Receiver<ThreadStarted<E>>,
) -> Result<(), StartFailure<E>> {
    let completion = crate::group::shutdown::wait_rollback(&owner.kill);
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
        Ok(Err(error)) => er_new!(LaunchError::new(AktorStartReason::OwnerGone), error),
        Err(error) => {
            let error = error.er_share();
            let reason = if owner.kill.is_stopping() {
                AktorStartReason::Stopping
            } else {
                owner
                    .kill
                    .fail_startup(AktorFailureInput::from_tree(er_new!(
                        owner.source(crate::AktorPhase::Start),
                        error.clone()
                    )));
                AktorStartReason::OwnerGone
            };

            er_new!(LaunchError::new(reason), error)
        }
    };

    Err(failure)
}
