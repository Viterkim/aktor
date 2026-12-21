use super::*;
use crate::{
    AktorCleanupFailure, AktorExecution, AktorFailureInput, AktorGroup, AktorPhase,
    AktorSetupError, AktorStartReason, AktorStuck, OwnerExit, OwnerOutcome,
    executor::{Driver, Spawner},
    group::shutdown::drop_panic,
    message::{LocalFuture, Message, consumed},
    operation::hooks::CallHooks,
    owner_tasks::{JobOwner, LocalWork},
    panic::panic_texts,
    serve::{self, Interval, Registered, Serve, Served, Started},
};
use core::{any::Any, future::Future, ops::AsyncFnOnce};
use tokio::sync::mpsc;

type State = Box<dyn Any>;
type ThreadStart = LocalFuture<'static, serve::Init<State>>;
type ThreadEnd = Box<dyn FnOnce(State) -> LocalFuture<'static, Result<(), AktorCleanupFailure>>>;

pub type ThreadStarted<E> = ErResult<Started<E>, DriverErr>;

#[derive(Er)]
pub(crate) struct DriverErr;

pub(crate) struct Launched<S, E> {
    pub actor: Aktor<S>,
    pub owner: Arc<JobOwner>,
    pub started: oneshot::Receiver<ThreadStarted<E>>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum ThreadBackend {
    #[cfg(feature = "tokio")]
    Tokio,
    #[cfg(feature = "std_thread")]
    Std,
}

pub struct ThreadSetup<S> {
    pub name: String,
    pub capacity: usize,
    pub backend: ThreadBackend,
    pub stuck: AktorStuck,
    pub hooks: CallHooks<S>,
    pub intervals: Vec<Interval<Message>>,
}

#[derive(Er)]
pub(crate) struct LaunchErr {
    pub reason: AktorStartReason,
}
pub(crate) fn launch<S, E, Start, End, EndFuture>(
    group: &mut AktorGroup,
    ThreadSetup {
        name,
        capacity,
        backend,
        stuck,
        hooks,
        intervals,
    }: ThreadSetup<S>,
    start: Start,
    end: End,
) -> ErResult<Launched<S, E>, LaunchErr>
where
    S: 'static,
    E: Send + 'static,
    Start: AsyncFnOnce() -> Result<S, (E, String)> + Send + 'static,
    End: FnOnce(S) -> EndFuture + Send + 'static,
    EndFuture: Future<Output = Result<(), AktorCleanupFailure>> + 'static,
{
    let (kind, spawner) = prepare(group, backend, &name)?;
    let kill = group.killswitch();
    let (handle, mailbox) = crate::queue::channel(capacity).er(AktorStartReason::InvalidSetup(
        AktorSetupError::InvalidCapacity(capacity),
    ))?;

    let Registered {
        force,
        job_owner,
        served,
        ..
    } = serve::register(group, name.clone(), kind, &handle, stuck).er_with(|error| error.reason)?;

    let (owner_served, thread_served) = mpsc::unbounded_channel();
    let (tell, started) = oneshot::channel();
    let life = kill.track_thread(stuck);
    let (joining, thread) = oneshot::channel();
    observe(&spawner, &job_owner, served, thread_served, thread)?;

    let owner = handle.clone();
    let registered = job_owner.clone();
    let owner_served_outer = owner_served.clone();
    let dedicated = Dedicated::spawn(name, Some(life), handle.finished.clone(), move || {
        let driver = match Driver::new(backend) {
            Ok(driver) => driver,
            Err(cause) => {
                let error = cause.er_share();
                never_ran(&owner_served, &job_owner, error.clone());
                let _ = tell.send(Err(er_new!(DriverErr, error)));
                return Some(());
            }
        };

        let actor = Serve::<Message, ThreadStart, ThreadEnd> {
            report: serve::Report::new(owner_served, job_owner.clone(), mailbox.admission.clone()),
            mailbox,
            handle: Arc::downgrade(&owner),
            force,
            job_owner,
            start: Box::pin(async move {
                match start().await {
                    Ok(state) => Ok(Box::new(state) as State),
                    Err((error, report)) => Err((Box::new(error) as serve::InitError, report)),
                }
            }),
            end: Box::new(move |state| {
                let state = state.downcast::<S>().unwrap_or_else(|_| consumed());
                Box::pin(end(*state))
            }),
            hooks: serve::hooks(hooks),
            intervals,
            stuck,
            clock: driver.clock(),
            yields: false,
            ready: Box::new(move |started| {
                let _ = tell.send(Ok(started.typed::<E>()));
            }),
        };
        run(&driver, actor);

        Some(())
    });

    let dedicated = match dedicated {
        Ok(dedicated) => dedicated,
        Err(error) => {
            let error = er_new!(error).er_share();
            never_ran(&owner_served_outer, &registered, error.clone());
            er_bail!(LaunchErr::new(AktorStartReason::SpawnFailed), error);
        }
    };

    let _ = joining.send(ThreadJoin {
        thread: dedicated,
        spawner,
    });

    Ok(Launched {
        actor: Aktor {
            handle: Handle::new(handle),
            kill,
        },
        owner: registered,
        started,
    })
}

fn run(driver: &Driver, actor: Serve<Message, ThreadStart, ThreadEnd>) {
    let kill = actor.job_owner.kill.clone();
    let serving = serve::serve::<Message, LocalWork, _, _, _>(actor);

    driver.block_on(kill.polled(serving));
}

fn prepare(
    group: &AktorGroup,
    backend: ThreadBackend,
    name: &str,
) -> ErResult<(AktorExecution, Spawner), LaunchErr> {
    let kind = match backend {
        #[cfg(feature = "std_thread")]
        ThreadBackend::Std => AktorExecution::StdThread,
        #[cfg(feature = "tokio")]
        ThreadBackend::Tokio => AktorExecution::TokioThread,
    };

    match group.spawner(backend) {
        Ok(spawner) => Ok((kind, spawner)),
        Err(cause) => {
            let reason = cause.top.start_reason();
            let failure = cause.er_share();
            group
                .killswitch()
                .fail_startup(AktorFailureInput::from_tree(er_new!(
                    crate::AktorFailureSource::actor((), name, kind, AktorPhase::Start),
                    failure.clone()
                )));
            er_bail!(LaunchErr::new(reason), failure);
        }
    }
}

fn observe(
    spawner: &Spawner,
    owner: &Arc<JobOwner>,
    served: mpsc::UnboundedSender<Served>,
    mut thread_served: mpsc::UnboundedReceiver<Served>,
    thread: oneshot::Receiver<ThreadJoin>,
) -> ErResult<(), LaunchErr> {
    let observer = owner.clone();
    let observer_served = served.clone();

    let observing = spawner.spawn_named("aktor observer", async move {
        use futures_util::FutureExt;

        let observe = async {
            let outcome = thread_served.recv().await?;
            let Ok(thread) = thread.await else {
                return Some(outcome);
            };

            Some(thread.wait(&observer, outcome).await)
        };

        match std::panic::AssertUnwindSafe(observe).catch_unwind().await {
            Ok(Some(served)) => {
                let _ = observer_served.send(served);
            }
            Ok(None) => {}
            Err(payload) => {
                observer.kill.fail(AktorFailureInput::from_tree(er_new!(
                    observer.source(AktorPhase::Join),
                    panic_texts(&payload)
                )));
                drop_panic(payload, &observer.kill, observer.source(AktorPhase::Drop));
            }
        }
    });

    if let Err(error) = observing {
        let error = error.er_share();
        never_ran(&served, owner, error.clone());
        er_bail!(LaunchErr::new(AktorStartReason::SpawnFailed), error);
    }

    Ok(())
}

fn never_ran<E: core::error::Error + Send + Sync + 'static>(
    served: &mpsc::UnboundedSender<Served>,
    owner: &JobOwner,
    error: ErSharedTree<E>,
) {
    owner
        .kill
        .fail_startup(AktorFailureInput::from_tree(er_new!(
            owner.source(AktorPhase::Start),
            error
        )));

    let _ = served.send(Served {
        #[cfg(any(all(feature = "tokio", not(target_family = "wasm")), feature = "bevy"))]
        owner_lost: false,
        outcome: OwnerOutcome {
            retirement: OwnerExit::Released,
            init: crate::InitState::NeverEntered,
            ran_past_grace: false,
        },
    });
}

impl ThreadJoin {
    async fn wait(self, owner: &JobOwner, mut served: Served) -> Served {
        let joined = self.spawner.join(self.thread).await;
        served.outcome.after_thread_join(&owner.kill);

        if let Err(cause) = joined {
            let failure =
                AktorFailureInput::from_tree(er_new!(owner.source(AktorPhase::Join), cause));
            owner.kill.record_failure(failure, false, |_| {});
        }

        served
    }
}
