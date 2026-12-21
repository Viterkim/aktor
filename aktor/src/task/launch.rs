use super::*;
#[cfg(all(feature = "tokio", not(target_family = "wasm")))]
use crate::setup::kind::TokioTask;
use crate::{
    AktorConfigured, AktorExecution, AktorGroup, AktorGroupError, AktorHooks, AktorSetupError,
    AktorStartReason, AktorStuck, LaunchError,
    owner_tasks::SendWork,
    queue::Mailbox,
    serve::{self, Join, Registered, Serve, Started, TaskJoin},
    setup::{StartFailure, group::SharedReady, validation_error},
};
use er::*;
use hooks::AktorTaskInterval;

type TaskStart = AktorTaskFuture<'static, serve::Init<State>>;
type TaskEnd = Box<dyn FnOnce(State) -> crate::setup::closures::AktorEndFuture + Send>;

struct RegisteredTask {
    name: String,
    stuck: AktorStuck,
    kill: AktorKillSwitch,
    registration: Registered,
    #[cfg(not(target_family = "wasm"))]
    life: crate::group::ThreadLife,
}

struct Callbacks {
    start: TaskStart,
    end: TaskEnd,
    hooks: CallHooks<dyn Any>,
    intervals: Vec<serve::Interval<Message>>,
}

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

pub(crate) fn ready<S: 'static, E: Send + 'static>(
    task: AktorTask<S>,
    started: oneshot::Receiver<Started<E>>,
    group: AktorGroup,
) -> SharedReady<AktorTask<S>, E> {
    Box::pin(async move {
        wait_for_start(started, group).await?;
        Ok(task)
    })
}

#[inline(never)]
async fn wait_for_start<E: Send + 'static>(
    mut started: oneshot::Receiver<Started<E>>,
    group: AktorGroup,
) -> Result<(), StartFailure<E>> {
    let kill = group.killswitch();
    let completion = crate::group::shutdown::wait_rollback(&kill);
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
}

pub(crate) fn start_sync_on<S, Start, Fut, Kind, End, CM, E>(
    stuck: AktorStuck,
    setup: crate::setup::Prepared<S, Start, Kind, End, CM>,
    group: &mut AktorGroup,
    clock: Clock,
    spawn: impl Fn(TaskOwner) -> TaskJoin,
) -> TaskSyncLaunch<S, E>
where
    S: Send + 'static,
    Start: FnOnce() -> Fut + Send + 'static,
    Fut: Future<Output = Result<S, (E, String)>> + Send + 'static,
    E: Send + 'static,
    End: crate::setup::closures::AktorSendEnd<S, CM>,
    Kind: crate::setup::kind::AktorMode<
            Each<S> = dyn FnMut(&mut S, AktorOperation) + Send,
            Interval<S> = dyn AktorTaskInterval<S> + Send,
        >,
{
    let kind = Kind::EXECUTION;
    let (inner, mailbox) = channel(group, &setup.name, setup.capacity, kind)?;

    let AktorConfigured {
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

    let task = register(group, name, &inner, kind, stuck)?;
    let intervals = intervals
        .into_iter()
        .map(|interval| {
            let run = Arc::new(Mutex::new(Some(interval.run)));

            serve::Interval {
                every: interval.every,
                message: Box::new(move |due| interval_message(run.clone(), due))
                    as Box<dyn FnMut(serve::Due) -> Message + Send>,
            }
        })
        .collect();

    let (released, release) = oneshot::channel();
    let owner = Arc::new(ReturnSlot {
        slot: Mutex::new(Slot::Away(None)),
        job_owner: task.registration.job_owner.clone(),
        _released: release,
    });

    let callbacks = Callbacks {
        start: Box::pin(async move {
            let state = match start().await {
                Ok(state) => state,
                Err((error, report)) => return Err((Box::new(error) as serve::InitError, report)),
            };

            let lease = AktorTaskState {
                value: Some(Box::new(state)),
                owner: owner.clone(),
            };
            Ok(Box::new(Leased {
                owner,
                lease: Some(lease),
            }) as State)
        }),
        end: Box::new(move |state| {
            Box::pin(async move {
                let state = state
                    .downcast::<Leased<S>>()
                    .unwrap_or_else(|_| crate::message::consumed());
                end.finish(state.into_inner().await).await
            })
        }),
        hooks: serve::hooks(CallHooks {
            before_each,
            after_each,
        }),
        intervals,
    };

    let (kill, started) = launch(task, &inner, mailbox, callbacks, released, clock, &spawn);

    let task = AktorTask {
        inner,
        kill,
        role: PhantomData,
    };

    Ok((task, started))
}

type Channel = (Arc<HandleInner<Message>>, Mailbox<Message>);

#[inline(never)]
fn channel<E: 'static>(
    group: &mut AktorGroup,
    name: &str,
    capacity: usize,
    kind: AktorExecution,
) -> Result<Channel, StartFailure<E>> {
    let invalid = || AktorStartReason::InvalidSetup(AktorSetupError::InvalidCapacity(capacity));
    match crate::queue::channel(capacity).er(invalid) {
        Ok(channel) => Ok(channel),
        Err(error) => Err(validation_error(group, name, kind, error)),
    }
}

#[inline(never)]
fn register<E: 'static>(
    group: &mut AktorGroup,
    name: String,
    inner: &Arc<HandleInner<Message>>,
    kind: AktorExecution,
    stuck: AktorStuck,
) -> Result<RegisteredTask, StartFailure<E>> {
    let kill = group.killswitch();
    let registration = serve::register(group, name.clone(), kind, inner, stuck)
        .er_with(|error| LaunchError::new(error.reason))?;

    Ok(RegisteredTask {
        #[cfg(not(target_family = "wasm"))]
        life: kill.track_thread(stuck),
        name,
        stuck,
        kill,
        registration,
    })
}

#[inline(never)]
fn launch<E: Send + 'static>(
    setup: RegisteredTask,
    inner: &Arc<HandleInner<Message>>,
    mailbox: Mailbox<Message>,
    callbacks: Callbacks,
    released: oneshot::Sender<()>,
    clock: Clock,
    spawn: &dyn Fn(TaskOwner) -> TaskJoin,
) -> (AktorKillSwitch, oneshot::Receiver<Started<E>>) {
    let Registered {
        force,
        job_owner,
        served,
        join,
    } = setup.registration;

    let kind = job_owner.kind;
    let (tell, started) = oneshot::channel();
    let actor = Serve {
        report: serve::Report::new(served, job_owner.clone(), mailbox.admission.clone()),
        mailbox,
        handle: Arc::downgrade(inner),
        force,
        job_owner,
        start: callbacks.start,
        end: callbacks.end,
        hooks: callbacks.hooks,
        intervals: callbacks.intervals,
        stuck: setup.stuck,
        clock,
        yields: shares_threads(clock),
        ready: Box::new(move |started| {
            let _ = tell.send(started.typed::<E>());
        }),
    };

    let future = run(
        actor,
        inner.clone(),
        #[cfg(not(target_family = "wasm"))]
        setup.life,
    );
    let task = spawn(TaskOwner {
        future: Some(future),
        kill: setup.kill.clone(),
        kind,
        name: setup.name,
    });

    let _ = join.send(Join { task, released });

    (setup.kill, started)
}

fn run(
    actor: Serve<Message, TaskStart, TaskEnd>,
    mailbox_owner: Arc<HandleInner<Message>>,
    #[cfg(not(target_family = "wasm"))] life: crate::group::ThreadLife,
) -> TaskOwnerFuture {
    Box::pin(async move {
        #[cfg(not(target_family = "wasm"))]
        let _life = life;

        let kill = actor.job_owner.kill.clone();
        let serving = serve::serve::<Message, SendWork, _, _, _>(actor);

        kill.polled(serving).await;
        drop(mailbox_owner);
    })
}

fn interval_message<S: Send + 'static>(run: IntervalRun<S>, due: serve::Due) -> Message {
    super::impls::message(
        AktorOperation::INTERVAL,
        IntervalJob {
            run,
            future: None,
            _due: due,
        },
    )
}

// Tokio has its own coop budget, other executors need manual yields so other tasks get a turn.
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
