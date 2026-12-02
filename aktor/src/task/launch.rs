use super::*;
#[cfg(all(feature = "tokio", not(target_family = "wasm")))]
use crate::setup::kind::TokioTask;
use crate::{
    AktorGroup, AktorGroupError, AktorHooks, AktorNew, AktorSetupError, AktorStartReason,
    LaunchError,
    owner_tasks::SendWork,
    serve::{self, Join, Registered, Serve, Started, TaskJoin},
    setup::{StartFailure, validation_error},
};
use er::*;
use hooks::AktorTaskInterval;

type TaskSyncLaunch<S, E> = Result<(AktorTask<S>, oneshot::Receiver<Started<E>>), StartFailure<E>>;

#[cfg(all(feature = "tokio", not(target_family = "wasm")))]
pub(crate) fn start_sync<S, Start, Fut, End, CM, E>(
    setup: crate::setup::Prepared<S, Start, TokioTask, End, CM>,
    group: &mut AktorGroup,
) -> TaskSyncLaunch<S, E>
where
    S: Send + 'static,
    Start: FnOnce() -> Fut + Send + 'static,
    Fut: Future<Output = Result<S, (E, String)>> + Send + 'static,
    E: Send + 'static,
    End: crate::setup::closures::AktorSendEnd<S, CM>,
{
    let runtime = setup.kind.runtime.clone();
    start_sync_on(setup.kind.stuck, setup, group, Clock::Tokio, |future| {
        TaskJoin::Tokio(runtime.spawn(future.run()))
    })
}

pub(crate) fn ready<E: Send + 'static>(
    mut started: oneshot::Receiver<Started<E>>,
    group: AktorGroup,
) -> crate::setup::AktorReady<AktorGroup, E> {
    Box::pin(async move {
        let kill = group.killswitch();
        let completion = crate::group::shutdown::wait_rollback(&group.killswitch());
        let missing = || {
            LaunchError::new(if kill.is_stopping() {
                AktorStartReason::Stopping
            } else {
                AktorStartReason::OwnerGone
            })
        };
        let started = tokio::select! {
            biased;
            started = &mut started => started.er(missing)?,
            _ = completion => started.try_recv().er(missing)?,
        };

        match started {
            Started::Ready => Ok(()),
            Started::Init(failure) => Err(failure),
            Started::Cut => Err(er_new!(
                LaunchError::new(AktorStartReason::Stopping),
                AktorGroupError::Stopping
            )),
        }
    })
}

pub(crate) fn start_sync_on<S, Start, Fut, Kind, End, CM, E>(
    stuck: crate::AktorStuck,
    setup: crate::setup::Prepared<S, Start, Kind, End, CM>,
    group: &mut AktorGroup,
    clock: Clock,
    spawn: impl FnOnce(TaskOwner) -> TaskJoin,
) -> TaskSyncLaunch<S, E>
where
    S: Send + 'static,
    Start: FnOnce() -> Fut + Send + 'static,
    Fut: Future<Output = Result<S, (E, String)>> + Send + 'static,
    E: Send + 'static,
    End: crate::setup::closures::AktorSendEnd<S, CM>,
    Kind: crate::setup::kind::AktorMode<
            Each<S> = dyn FnMut(&mut S, Operation) + Send,
            Interval<S> = dyn AktorTaskInterval<S> + Send,
        >,
{
    let kind = Kind::EXECUTION;
    let capacity = setup.capacity;

    let invalid = || AktorStartReason::InvalidSetup(AktorSetupError::InvalidCapacity(capacity));

    let (inner, mailbox) = match crate::queue::channel(capacity).er(invalid) {
        Ok(channel) => channel,
        Err(error) => return Err(validation_error(group, &setup.name, kind, error)),
    };

    let AktorNew {
        name,
        start,
        end,
        hooks,
        ..
    } = setup;
    let AktorHooks {
        intervals,
        before_each,
        after_each,
    } = hooks;
    let kill = group.killswitch();

    let Registered {
        force,
        served,
        join,
    } = serve::register(group, name.clone(), kind, &inner, stuck)
        .er_with(|error| LaunchError::new(error.reason))?;

    #[cfg(not(target_family = "wasm"))]
    let life = kill.track_thread(name.clone(), stuck);
    let (tell, started) = oneshot::channel();
    let intervals = intervals
        .into_iter()
        .map(|interval| {
            let run = Arc::new(parking_lot::Mutex::new(interval.run));

            serve::Interval {
                every: interval.every,
                message: Box::new(move |due| interval_message(run.clone(), due))
                    as Box<dyn FnMut(serve::Due) -> Message<S> + Send>,
            }
        })
        .collect();

    // Made up front, so the group can still see the state after the task when a lease kept it.
    let owner = Arc::new(Mutex::new(None));
    let state = Arc::downgrade(&owner);
    let released = Box::pin(async move {
        if let Some(state) = state.upgrade() {
            let value = state.lock().await.take();
            drop(value);
        }
    });

    let actor = serve::serve::<S, Message<S>, SendWork, E, _, _, _, _>(Serve {
        report: serve::Report::new(
            served,
            name.clone(),
            kind,
            kill.clone(),
            mailbox.admission.clone(),
        ),
        name: name.clone(),
        kind,
        kill: kill.clone(),
        mailbox,
        handle: Arc::downgrade(&inner),
        force,
        start: async move {
            let state = start().await?;

            *owner.lock().await = Some(state);
            Ok(Leased { owner, lease: None })
        },
        end: move |state: Leased<S>| async move {
            match state.into_inner().await {
                Some(state) => end.finish(state).await,
                None => Ok(()),
            }
        },
        hooks: CallHooks {
            before_each,
            after_each,
        },
        intervals,
        stuck,
        clock,
        yields: shares_threads(clock),
        ready: move |started| {
            // The group records startup even when the caller drops the receipt.
            let _ = tell.send(started);
        },
    });

    let mailbox_owner = inner.clone();
    let future = Box::pin(async move {
        #[cfg(not(target_family = "wasm"))]
        let _life = life;

        actor.await;
        drop(mailbox_owner);
    });
    let task = spawn(TaskOwner {
        future: Some(future),
        kill: kill.clone(),
        kind,
        name,
    });

    // Shutdown can already have dropped the join receiver.
    let _ = join.send(Join { task, released });

    let task = AktorTask {
        inner,
        kill,
        role: PhantomData,
    };

    Ok((task, started))
}

fn interval_message<S: Send + 'static>(
    run: Arc<parking_lot::Mutex<Box<dyn AktorTaskInterval<S> + Send>>>,
    due: serve::Due,
) -> Message<S> {
    Message {
        operation: Operation::INTERVAL,
        job: Box::pin(IntervalJob {
            run,
            future: None,
            relock: None,
            _due: due,
        }),
    }
}

/// Tokio budgets its own tasks. The others share their threads with no budget, so the actor gives
/// them a turn now and then.
fn shares_threads(clock: Clock) -> bool {
    match clock {
        #[cfg(all(feature = "tokio", not(target_family = "wasm")))]
        Clock::Tokio => false,
        #[cfg(all(feature = "std_thread", not(target_family = "wasm")))]
        Clock::Std => true,
        #[cfg(target_family = "wasm")]
        Clock::Browser => true,
    }
}
