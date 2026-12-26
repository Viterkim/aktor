use super::{
    arguments::LocalStart,
    closures::{AktorEndCall, end_step, start_step},
    group::SharedReady,
    *,
};
#[cfg(aktor_dedicated)]
use crate::owner::ThreadBackend;
use crate::{
    Aktor, AktorFailureInput, AktorGroup, AktorNext,
    lock::{Mutex, lock},
    message::{self, Message},
    operation::{
        AktorOperation,
        hooks::{CallHooks, Turn},
    },
    owner::{self, Launched, ThreadSetup, ThreadStarted},
    owner_tasks::JobOwner,
    serve::{self, Due, InitError, Started},
};
use core::task::Poll;
use std::{ops::AsyncFnMut, sync::Arc};
use tokio::sync::oneshot;

#[cfg(aktor_tokio)]
impl<S, Args: 'static + Send, Start, End, EM: 'static, SM, X> Launch<AktorGroup>
    for AktorConfigured<S, AktorStart<Start, Args>, kind::TokioThread, End, (EM, SM)>
where
    S: 'static,
    End: AktorEndCall<S, EM> + Send + 'static,
    End::Err: 'static,
    Start: LocalStart<Args, Output = Result<S, X>> + InitShape<X::Err> + Send + 'static,
    X: AktorUserError<SM> + 'static,
    X::Err: Send + 'static,
{
    type Inputs = Args;
    type Given = Aktor<S>;
    type Err = X::Err;
    type Shape = <Start as InitShape<X::Err>>::Shape;
    type Ready = group::Starting<Self::Given, SharedReady>;

    actor_fields!(kind::TokioThread);

    fn launch(
        self,
        context: AktorStartContext<AktorGroup>,
        inputs: Args,
    ) -> AktorLaunch<AktorGroup, Self> {
        let this = pair_start!(self, inputs, local_call, EM, SM);

        launch_thread(this.kind.stuck, this, context, ThreadBackend::Tokio)
    }
}

#[cfg(aktor_std_thread)]
impl<S, Args: 'static + Send, Start, End, EM: 'static, SM, X> Launch<AktorGroup>
    for AktorConfigured<S, AktorStart<Start, Args>, kind::StdThread, End, (EM, SM)>
where
    S: 'static,
    End: AktorEndCall<S, EM> + Send + 'static,
    End::Err: 'static,
    Start: LocalStart<Args, Output = Result<S, X>> + InitShape<X::Err> + Send + 'static,
    X: AktorUserError<SM> + 'static,
    X::Err: Send + 'static,
{
    type Inputs = Args;
    type Given = Aktor<S>;
    type Err = X::Err;
    type Shape = <Start as InitShape<X::Err>>::Shape;
    type Ready = group::Starting<Self::Given, SharedReady>;

    actor_fields!(kind::StdThread);

    fn launch(
        self,
        context: AktorStartContext<AktorGroup>,
        inputs: Args,
    ) -> AktorLaunch<AktorGroup, Self> {
        let this = pair_start!(self, inputs, local_call, EM, SM);

        launch_thread(this.kind.stuck, this, context, ThreadBackend::Std)
    }
}

#[cfg(aktor_browser_threads)]
impl<S, Args: 'static + Send, Start, End, EM: 'static, SM, X> Launch<AktorGroup>
    for AktorConfigured<S, AktorStart<Start, Args>, kind::BrowserThread, End, (EM, SM)>
where
    S: 'static,
    End: AktorEndCall<S, EM> + Send + 'static,
    End::Err: 'static,
    Start: LocalStart<Args, Output = Result<S, X>> + InitShape<X::Err> + Send + 'static,
    X: AktorUserError<SM> + 'static,
    X::Err: Send + 'static,
{
    type Inputs = Args;
    type Given = Aktor<S>;
    type Err = X::Err;
    type Shape = <Start as InitShape<X::Err>>::Shape;
    type Ready = group::Starting<Self::Given, SharedReady>;

    actor_fields!(kind::BrowserThread);

    fn launch(
        self,
        context: AktorStartContext<AktorGroup>,
        inputs: Args,
    ) -> AktorLaunch<AktorGroup, Self> {
        let this = pair_start!(self, inputs, local_call, EM, SM);

        launch_thread(this.kind.stuck, this, context)
    }
}

type ThreadLaunch<S> = Result<group::Starting<Aktor<S>, SharedReady>, StartFailure>;

fn launch_thread<S, Start, Kind, End, CM: 'static, E>(
    stuck: crate::AktorStuck,
    setup: AktorConfigured<S, Start, Kind, End, CM>,
    mut context: AktorStartContext<AktorGroup>,
    #[cfg(aktor_dedicated)] backend: ThreadBackend,
) -> ThreadLaunch<S>
where
    S: 'static,
    Kind: AktorMode<
            Each<S> = dyn FnMut(&mut S, AktorOperation) + Send,
            Interval<S> = dyn AktorThreadInterval<S> + Send,
        >,
    End: AktorEndCall<S, CM> + Send + 'static,
    End::Err: 'static,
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
        turn,
    } = hooks;

    let mut timers = Vec::with_capacity(intervals.len());
    for interval in intervals {
        timers.push(serve::Interval {
            every: interval.every,
            message: interval.run.messages(),
        });
    }

    let setup = ThreadSetup {
        name,
        capacity,
        stuck,
        start: Box::new(move || start_step(start, |error| Box::new(error) as InitError)),
        end: Box::new(move |state| end_step::<S, CM>(end, state)),
        hooks: serve::hooks(CallHooks {
            before_each,
            after_each,
            turn: turn.map(on_state),
        }),
        intervals: timers,
    };

    let Launched {
        handle,
        kill,
        owner,
        started,
    } = owner::launch(
        &mut context.group,
        #[cfg(aktor_dedicated)]
        backend,
        setup,
    )
    .er_with(|error| error.reason)?;

    let ready: SharedReady = Box::pin(group::awaited(kill.clone(), ready(owner, started)));
    Ok(group::Starting::new(Aktor::new(handle, kill), ready))
}

fn on_state<S: 'static>(run: fn(&mut S) -> AktorNext) -> Turn {
    Box::new(move |state, _| {
        let state = state.downcast_mut().unwrap_or_else(|| message::consumed());
        Poll::Ready(run(state))
    })
}

// On the closure and not in the launch, so an actor without intervals doesn't compile the message.
pub trait AktorThreadInterval<S> {
    fn messages(self: Box<Self>) -> Box<dyn FnMut(Due) -> Message + Send>;
}
impl<S: 'static, F> AktorThreadInterval<S> for F
where
    F: for<'a> AsyncFnMut(&'a mut S) + Send + 'static,
{
    fn messages(self: Box<Self>) -> Box<dyn FnMut(Due) -> Message + Send> {
        let run = Arc::new(Mutex::new(Some(self)));

        Box::new(move |due| {
            let run = run.clone();

            message::detached(AktorOperation::INTERVAL, async move |state: &mut S, ()| {
                let _due = due;
                let work = lock(&run).take();

                if let Some(mut work) = work {
                    work(state).await;
                    *lock(&run) = Some(work);
                }
            })
        })
    }
}

#[derive(Er)]
enum ThreadSetupErr {
    Cut,
    ObserverGone,
}
async fn ready<E: core::error::Error + Send + Sync + 'static>(
    owner: Arc<JobOwner>,
    mut started: oneshot::Receiver<ThreadStarted<E>>,
) -> StartAnswer {
    let completion = crate::group::shutdown::wait_rollback(&owner.kill);
    let result = tokio::select! {
        biased;
        result = &mut started => result.er(ThreadSetupErr::observer_gone),
        _ = completion => started.try_recv().er(ThreadSetupErr::observer_gone),
    };

    let failure = match result {
        Ok(Ok(Started::Ready)) => return Ok(()),
        Ok(Ok(Started::Init(failure))) => LaunchError::arrived(failure),
        Ok(Ok(Started::Cut)) => ThreadSetupErr::Cut.er(AktorStartReason::Stopping),
        Ok(Err(error)) => error.er(AktorStartReason::OwnerGone),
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

            error.er(reason)
        }
    };

    Err(failure)
}
