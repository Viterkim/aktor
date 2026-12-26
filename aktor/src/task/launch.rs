use super::*;
#[cfg(aktor_tokio)]
use crate::setup::kind::TokioTask;
use crate::{
    AktorConfigured, AktorExecution, AktorGroup, AktorGroupError, AktorHooks, AktorStartReason,
    AktorStuck,
    owner_tasks::SendWork,
    serve::{self, Join, Registered, Serve, Started, TaskJoin},
    setup::{
        LaunchError, StartAnswer, StartFailure,
        group::{SharedReady, Starting, awaited},
    },
};
use er::*;
use hooks::AktorTaskInterval;

type TaskStart = AktorTaskFuture<'static, serve::Init<State>>;
type TaskEnd = Box<dyn FnOnce(State) -> crate::setup::closures::AktorEndFuture + Send>;

struct TaskSetup {
    name: String,
    kind: AktorExecution,
    stuck: AktorStuck,
    capacity: usize,
    clock: Clock,
}

struct Callbacks {
    start: TaskStart,
    end: TaskEnd,
    hooks: CallHooks<dyn Any>,
    intervals: Vec<serve::Interval<Message>>,
}

type CallbacksFor = Box<dyn FnOnce(Arc<JobOwner>, oneshot::Receiver<()>) -> Callbacks>;

type TaskLaunch<S> = Result<Starting<AktorOnTask<S>, SharedReady>, StartFailure>;

#[cfg(aktor_tokio)]
pub(crate) fn start<S, Start, Fut, End, CM, E>(
    setup: crate::AktorConfigured<S, Start, TokioTask, End, CM>,
    group: AktorGroup,
) -> TaskLaunch<S>
where
    S: Send + 'static,
    Start: FnOnce() -> Fut + Send + 'static,
    Fut: Future<Output = Result<S, (E, String)>> + Send + 'static,
    E: Send + 'static,
    End: crate::setup::closures::AktorSendEnd<S, CM>,
{
    let runtime = setup.kind.runtime.clone();
    start_on(setup.kind.stuck, setup, group, Clock::Tokio, move |task| {
        on_tokio(&runtime, task)
    })
}

#[cfg(aktor_tokio)]
fn on_tokio(runtime: &tokio::runtime::Handle, task: TaskOwner) -> TaskJoin {
    TaskJoin::Tokio(runtime.spawn(task.run()))
}

async fn wait_for_start(mut started: oneshot::Receiver<Started>, group: AktorGroup) -> StartAnswer {
    let kill = group.killswitch();
    let completion = crate::group::shutdown::wait_rollback(&kill);
    let missing = || {
        if kill.is_stopping() {
            AktorStartReason::Stopping
        } else {
            AktorStartReason::OwnerGone
        }
    };
    let started = tokio::select! {
        biased;
        started = &mut started => started.er(|_| missing())?,
        _ = completion => started.try_recv().er(|_| missing())?,
    };

    match started {
        Started::Ready => Ok(()),
        Started::Init(failure) => Err(LaunchError::arrived(failure)),
        Started::Cut => Err(AktorGroupError::Stopping.er(AktorStartReason::Stopping)),
    }
}

pub(crate) fn start_on<S, Start, Fut, Kind, End, CM, E>(
    stuck: AktorStuck,
    setup: crate::AktorConfigured<S, Start, Kind, End, CM>,
    group: AktorGroup,
    clock: Clock,
    spawn: impl Fn(TaskOwner) -> TaskJoin,
) -> TaskLaunch<S>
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

    let callbacks: CallbacksFor = Box::new(move |job_owner, release| {
        let owner = Arc::new(ReturnSlot {
            slot: Mutex::new(Slot::Away(Theirs::default())),
            job_owner,
            _released: release,
        });

        Callbacks {
            start: Box::pin(async move {
                let state = match start().await {
                    Ok(state) => state,
                    Err((error, report)) => {
                        return Err((Box::new(error) as serve::InitError, report));
                    }
                };

                let lease = AktorOnTaskState {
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
                turn: turn.map(on_lease),
            }),
            intervals: timers,
        }
    });

    let task = TaskSetup {
        name,
        kind: Kind::EXECUTION,
        stuck,
        capacity,
        clock,
    };
    let (inner, kill, ready) = launch(group, task, callbacks, &spawn)?;
    let handle = AktorOnTask {
        inner,
        kill,
        role: PhantomData,
    };

    Ok(Starting::new(handle, ready))
}

fn on_lease<S: 'static>(run: fn(&mut S) -> crate::AktorNext) -> crate::operation::hooks::Turn {
    Box::new(move |state, cx| impls::leased::<S>(state).poll_turn(cx, run))
}

type TaskParts = (Arc<HandleInner<Message>>, AktorKillSwitch, SharedReady);

fn launch(
    mut group: AktorGroup,
    setup: TaskSetup,
    callbacks: CallbacksFor,
    spawn: &dyn Fn(TaskOwner) -> TaskJoin,
) -> Result<TaskParts, StartFailure> {
    let TaskSetup {
        name,
        kind,
        stuck,
        capacity,
        clock,
    } = setup;

    let (inner, mailbox) = crate::queue::channel(capacity);
    let kill = group.killswitch();
    let Registered {
        force,
        job_owner,
        served,
        join,
    } = serve::register(&mut group, name, kind, inner.clone(), stuck)
        .er_with(|error| error.reason)?;
    #[cfg(not(target_family = "wasm"))]
    let life = kill.track_thread(stuck);

    let (released, release) = oneshot::channel();
    let callbacks = callbacks(job_owner.clone(), release);

    let (tell, started) = oneshot::channel();
    let actor = Serve {
        report: serve::Report::new(served, job_owner.clone(), mailbox.admission.clone()),
        mailbox,
        handle: Arc::downgrade(&inner),
        force,
        job_owner: job_owner.clone(),
        start: callbacks.start,
        end: callbacks.end,
        hooks: callbacks.hooks,
        intervals: callbacks.intervals,
        stuck,
        clock,
        ready: Box::new(move |started| {
            let _ = tell.send(started);
        }),
    };

    let running = Serving {
        polls: kill.polls(),
        serving: Box::pin(serve::serve::<Message, SendWork, _, _, _>(actor)),
        _mailbox: inner.clone(),
        #[cfg(not(target_family = "wasm"))]
        _life: life,
    };
    let task = spawn(TaskOwner {
        running: Some(running),
        owner: job_owner,
    });

    let _ = join.send(Join { task, released });

    let ready = awaited(kill.clone(), wait_for_start(started, group));
    Ok((inner, kill, Box::pin(ready)))
}

pub fn interval_message<S: Send + 'static>(run: IntervalRun<S>, due: serve::Due) -> Message {
    Message::new(
        AktorOperation::INTERVAL,
        Arc::new(IntervalJob {
            run,
            tick: Mutex::new(Tick::Due),
            _due: due,
        }),
    )
}
