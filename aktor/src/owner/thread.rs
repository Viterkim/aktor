use super::*;
use crate::{
    AktorCleanupFailure, AktorExecution, AktorFailureInput, AktorGroup, AktorKillSwitch,
    AktorPhase, AktorSetupError, AktorStartReason, AktorStuck, OwnerExit, OwnerOutcome,
    executor::Driver,
    group::shutdown::drop_panic,
    message::Message,
    operation::hooks::CallHooks,
    owner_tasks::LocalWork,
    panic::panic_tree,
    serve::{self, Interval, Registered, Serve, Served, Started},
};
use core::future::Future;
use tokio::sync::mpsc;

type ThreadStarted<E> = ErResult<Started<E>, DriverErr>;

#[derive(Er)]
pub(crate) struct DriverErr;

pub(crate) struct Launched<S, E> {
    pub actor: Aktor<S>,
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
    pub intervals: Vec<Interval<Message<S>>>,
}

#[derive(Er)]
pub(crate) struct LaunchErr {
    pub reason: AktorStartReason,
}
pub(crate) fn launch<S, E, Start, StartFuture, End, EndFuture>(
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
    Start: FnOnce() -> StartFuture + Send + 'static,
    StartFuture: Future<Output = Result<S, (E, String)>>,
    End: FnOnce(S) -> EndFuture + Send + 'static,
    EndFuture: Future<Output = Result<(), AktorCleanupFailure>>,
{
    let kind = match backend {
        #[cfg(feature = "std_thread")]
        ThreadBackend::Std => AktorExecution::StdThread,
        #[cfg(feature = "tokio")]
        ThreadBackend::Tokio => AktorExecution::TokioThread,
    };
    let kill = group.killswitch();

    let spawner = match group.spawner(backend) {
        Ok(spawner) => spawner,
        Err(cause) => {
            let reason = cause.top.start_reason();
            let failure = cause.er_share();
            kill.fail_startup(AktorFailureInput::from_tree(er_new!(
                crate::AktorFailureSource::actor((), name, kind, crate::AktorPhase::Start),
                failure.clone()
            )));
            er_bail!(LaunchErr::new(reason), failure);
        }
    };

    let (handle, mailbox) = crate::queue::channel(capacity).er(AktorStartReason::InvalidSetup(
        AktorSetupError::InvalidCapacity(capacity),
    ))?;

    let Registered { force, served, .. } =
        serve::register(group, name.clone(), kind, &handle, stuck).er_with(|error| error.reason)?;
    let (owner_served, mut thread_served) = mpsc::unbounded_channel();
    let (tell, started) = oneshot::channel();
    let life = kill.track_thread(name.clone(), stuck);
    let owner = handle.clone();
    let owner_kill = kill.clone();
    let owner_name = name.clone();
    let (joining, thread) = oneshot::channel();
    let observer_kill = kill.clone();
    let observer_name = name.clone();
    let observer_served = served.clone();

    // Joins the thread as soon as the actor is done, so its completion doesn't wait for the
    // group to stop. The group gets the outcome after the join. The executor would drop a panic
    // from here unseen, so it goes in the report before the sender drops and the group finds the
    // outcome missing.
    let observing = spawner.spawn_named("aktor observer", async move {
        use futures_util::FutureExt;

        let observe = async {
            let outcome = thread_served.recv().await?;
            let Ok(thread) = thread.await else {
                return Some(outcome);
            };

            Some(ThreadJoin::wait(thread, &observer_kill, &observer_name, kind, outcome).await)
        };

        match std::panic::AssertUnwindSafe(observe).catch_unwind().await {
            Ok(Some(served)) => {
                // The group can finish before this thread joins.
                let _ = observer_served.send(served);
            }
            Ok(None) => {}
            Err(payload) => {
                let source = |phase| {
                    crate::AktorFailureSource::actor((), observer_name.clone(), kind, phase)
                };

                observer_kill.fail(AktorFailureInput::from_tree(er_new!(
                    source(AktorPhase::Join),
                    panic_tree(&payload)
                )));
                drop_panic(payload, &observer_kill, source(AktorPhase::Drop));
            }
        }
    });

    if let Err(error) = observing {
        let error = error.er_share();
        never_ran(&served, name, kind, &kill, error.clone());
        er_bail!(LaunchErr::new(AktorStartReason::SpawnFailed), error);
    }

    let owner_served_outer = owner_served.clone();
    let dedicated = Dedicated::spawn(
        name.clone(),
        Some(life),
        handle.finished.clone(),
        move || {
            let driver = match Driver::new(backend) {
                Ok(driver) => driver,
                Err(cause) => {
                    let error = cause.er_share();
                    never_ran(&owner_served, owner_name, kind, &owner_kill, error.clone());
                    // The group already recorded the driver failure.
                    let _ = tell.send(Err(er_new!(DriverErr, error)));
                    return Some(());
                }
            };

            driver.block_on(serve::serve::<S, Message<S>, LocalWork, E, _, _, _, _>(
                Serve {
                    report: serve::Report::new(
                        owner_served,
                        owner_name.clone(),
                        kind,
                        owner_kill.clone(),
                        mailbox.admission.clone(),
                    ),
                    name: owner_name,
                    kind,
                    kill: owner_kill,
                    mailbox,
                    handle: Arc::downgrade(&owner),
                    force,
                    start: async move { start().await },
                    end,
                    hooks,
                    intervals,
                    stuck,
                    clock: driver.clock(),
                    yields: false,
                    ready: move |started| {
                        // The starter may have abandoned its receipt.
                        let _ = tell.send(Ok(started));
                    },
                },
            ));

            Some(())
        },
    );

    let dedicated = match dedicated {
        Ok(dedicated) => dedicated,
        Err(error) => {
            let error = er_new!(error).er_share();
            never_ran(&owner_served_outer, name, kind, &kill, error.clone());
            er_bail!(LaunchErr::new(AktorStartReason::SpawnFailed), error);
        }
    };

    // The observer may already have exited.
    let _ = joining.send(ThreadJoin {
        thread: dedicated,
        spawner,
    });

    Ok(Launched {
        actor: Aktor {
            handle: Handle::new(handle),
            kill,
        },
        started,
    })
}

fn never_ran<E: core::error::Error + Send + Sync + 'static>(
    served: &mpsc::UnboundedSender<Served>,
    actor: String,
    kind: AktorExecution,
    kill: &AktorKillSwitch,
    error: ErSharedTree<E>,
) {
    kill.fail_startup(AktorFailureInput::from_tree(er_new!(
        crate::AktorFailureSource::actor((), actor, kind, crate::AktorPhase::Start),
        error
    )));

    // The startup failure is already in the group report.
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
    async fn wait(
        self,
        kill: &AktorKillSwitch,
        name: &str,
        kind: AktorExecution,
        mut served: Served,
    ) -> Served {
        let joined = self.spawner.join(self.thread).await;
        served.outcome.after_thread_join(kill);

        if let Err(cause) = joined {
            let failure = AktorFailureInput::from_tree(er_new!(
                crate::AktorFailureSource::actor(
                    (),
                    String::from(name),
                    kind,
                    crate::AktorPhase::Join
                ),
                cause
            ));
            kill.record_failure(failure, false, |_| {});
        }

        served
    }
}
