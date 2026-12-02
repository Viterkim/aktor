use super::*;
use crate::{
    AktorFailureSource, AktorGroup, AktorStartReason, OwnerExit, group::shutdown::contain,
};
#[cfg(any(all(feature = "tokio", not(target_family = "wasm")), feature = "bevy"))]
use tokio::sync::oneshot;

pub(crate) struct Registered {
    pub force: watch::Receiver<bool>,
    pub served: mpsc::UnboundedSender<Served>,
    #[cfg(any(all(feature = "tokio", not(target_family = "wasm")), feature = "bevy"))]
    pub join: oneshot::Sender<Join>,
}

/// How the group makes sure a task is gone after its actor reported. A thread host joins its
/// thread on its own, before it reports.
#[cfg(any(all(feature = "tokio", not(target_family = "wasm")), feature = "bevy"))]
pub struct Join {
    pub task: TaskJoin,
    /// The task's state. A lease someone kept can hold it past the task.
    pub released: core::pin::Pin<Box<dyn Future<Output = ()> + Send>>,
}

#[cfg(any(all(feature = "tokio", not(target_family = "wasm")), feature = "bevy"))]
pub enum TaskJoin {
    #[cfg(all(feature = "tokio", not(target_family = "wasm")))]
    Tokio(tokio::task::JoinHandle<()>),
    #[cfg(feature = "bevy")]
    Bevy(oneshot::Receiver<()>),
}

#[derive(Er)]
enum ObserveErr {
    Stopped,
    #[cfg(any(all(feature = "tokio", not(target_family = "wasm")), feature = "bevy"))]
    Join,
}

#[derive(Er)]
pub(crate) struct RegisterErr {
    pub reason: AktorStartReason,
}
pub(crate) fn register<M: Send + 'static>(
    group: &mut AktorGroup,
    name: String,
    kind: AktorExecution,
    handle: &Arc<HandleInner<M>>,
    stuck: AktorStuck,
) -> ErResult<Registered, RegisterErr> {
    let (forcing, force) = watch::channel(false);
    let (served, mut outcome) = mpsc::unbounded_channel();
    #[cfg(any(all(feature = "tokio", not(target_family = "wasm")), feature = "bevy"))]
    let (join, joined) = oneshot::channel::<Join>();
    let closing = handle.clone();
    let cancelled = handle.clone();
    let kill = group.killswitch();
    #[cfg(aktor_dedicated)]
    handle.admission.manage(kill.clone(), &name);
    let jobs = handle.jobs.upgrade().er(AktorStartReason::OwnerGone)?;
    let job_owner = Arc::new(crate::owner_tasks::JobOwner {
        starting: true.into(),
        admission: Arc::downgrade(&handle.admission),
        name: name.clone(),
        kind,
        kill: kill.clone(),
    });
    if jobs.owner.set(job_owner.clone()).is_err() {
        er_bail!(
            RegisterErr::new(AktorStartReason::SpawnFailed),
            "Actor jobs already have an owner"
        );
    }
    let starting = kill.clone();
    let cleanup = forcing.clone();
    let cancelling = kill.clone();
    let label = name.clone();
    #[cfg(not(target_family = "wasm"))]
    let admission = handle.admission.clone();

    // Waking a waiting caller runs its waker, which can panic. That's the caller's failure, the
    // group's shutdown goes on.
    group
        .register_owner(
            crate::group::shutdown::OwnerRegistration { name, kind, stuck },
            Box::new(move || {
                cleanup.send_replace(false);
                contain(
                    || closing.request_close(),
                    &starting,
                    AktorFailureSource::ApplicationTask,
                );
            }),
            Box::new(move |last_cut| {
                let cut = || {
                    contain(
                        || cancelled.admission.cut_jobs(&job_owner, last_cut),
                        &cancelling,
                        AktorFailureSource::ApplicationTask,
                    );
                    contain(
                        || {
                            forcing.send_replace(true);
                        },
                        &cancelling,
                        AktorFailureSource::ApplicationTask,
                    );
                    contain(
                        || cancelled.sender.nudge(),
                        &cancelling,
                        AktorFailureSource::ApplicationTask,
                    );
                };

                if last_cut {
                    contain(
                        || cancelled.admission.close(cut),
                        &cancelling,
                        AktorFailureSource::ApplicationTask,
                    );
                } else {
                    cut();
                }
            }),
            None,
            Box::pin(async move {
                let served = match outcome.recv().await {
                    Some(served) => served,
                    None => {
                        kill.retirement_publisher_lost();
                        kill.fail(
                            er_new!(
                                crate::AktorFailureSource::Actor {
                                    id: (),
                                    name: label.clone(),
                                    kind,
                                    phase: crate::AktorPhase::Join,
                                },
                                er_new!(ObserveErr::Stopped)
                            )
                            .into(),
                        );
                        Served {
                            outcome: OwnerOutcome {
                                retirement: OwnerExit::StillRunning,
                                init: crate::InitState::Unknown,
                                ran_past_grace: false,
                            },
                            #[cfg(any(
                                all(feature = "tokio", not(target_family = "wasm")),
                                feature = "bevy"
                            ))]
                            owner_lost: true,
                        }
                    }
                };

                #[cfg(not(target_family = "wasm"))]
                if let Err(error) = admission.wait_callbacks().await {
                    kill.fail(er_new!(AktorFailureSource::GroupDriver, error).into());
                }

                #[cfg(any(all(feature = "tokio", not(target_family = "wasm")), feature = "bevy"))]
                if let Ok(mut join) = joined.await {
                    return join
                        .wait(&kill, &label, kind, served.outcome, served.owner_lost)
                        .await;
                }

                served.outcome
            }),
        )
        .er_with(|err| err.start_reason())?;

    Ok(Registered {
        force,
        served,
        #[cfg(any(all(feature = "tokio", not(target_family = "wasm")), feature = "bevy"))]
        join,
    })
}

#[cfg(any(all(feature = "tokio", not(target_family = "wasm")), feature = "bevy"))]
impl Join {
    async fn wait(
        &mut self,
        kill: &AktorKillSwitch,
        name: &str,
        kind: AktorExecution,
        mut outcome: OwnerOutcome,
        owner_lost: bool,
    ) -> OwnerOutcome {
        match &mut self.task {
            #[cfg(all(feature = "tokio", not(target_family = "wasm")))]
            TaskJoin::Tokio(join) => {
                if let Err(error) = join.await
                    && !(error.is_cancelled() && owner_lost)
                {
                    let error = er_new!(ObserveErr::Join, error).er_share();
                    failed(kill, name, kind, crate::AktorPhase::Join, error.clone());
                    crate::group::shutdown::contain_drop(
                        error,
                        kill,
                        crate::AktorFailureSource::Actor {
                            id: (),
                            name: name.into(),
                            kind,
                            phase: crate::AktorPhase::Drop,
                        },
                    );
                }
            }
            #[cfg(feature = "bevy")]
            TaskJoin::Bevy(join) => {
                if let Err(error) = join.await
                    && !owner_lost
                {
                    failed(
                        kill,
                        name,
                        kind,
                        crate::AktorPhase::Join,
                        er_new!(ObserveErr::Join, error).er_share(),
                    );
                }
            }
        }

        if outcome.retirement == OwnerExit::StillRunning {
            self.released.as_mut().await;
            outcome.retirement = OwnerExit::Terminated;
        }

        outcome
    }
}

#[cfg(any(all(feature = "tokio", not(target_family = "wasm")), feature = "bevy"))]
fn failed(
    kill: &AktorKillSwitch,
    name: &str,
    kind: AktorExecution,
    phase: crate::AktorPhase,
    message: ErSharedTree<ObserveErr>,
) {
    kill.fail(
        er_new!(
            crate::AktorFailureSource::Actor {
                id: (),
                name: name.into(),
                kind,
                phase,
            },
            message
        )
        .into(),
    );
}
