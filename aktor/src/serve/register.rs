use super::*;
use crate::{
    AktorFailureInput, AktorFailureSource, AktorGroup, AktorStartReason, OwnerExit,
    group::shutdown::contain, queue::Admission,
};
#[cfg(any(all(feature = "tokio", not(target_family = "wasm")), feature = "bevy"))]
use tokio::sync::oneshot;

pub(crate) struct Registered {
    pub job_owner: Arc<JobOwner>,
    pub force: watch::Receiver<bool>,
    pub served: mpsc::UnboundedSender<Served>,
    #[cfg(any(all(feature = "tokio", not(target_family = "wasm")), feature = "bevy"))]
    pub join: oneshot::Sender<Join>,
}

#[cfg(any(all(feature = "tokio", not(target_family = "wasm")), feature = "bevy"))]
pub struct Join {
    pub task: TaskJoin,
    pub released: oneshot::Sender<()>,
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

trait Control: Send + Sync {
    fn admission(&self) -> &Arc<Admission>;
    fn close(&self);
    fn nudge(&self);
}
impl<M: Send> Control for HandleInner<M> {
    fn admission(&self) -> &Arc<Admission> {
        &self.admission
    }

    fn close(&self) {
        self.request_close();
    }

    fn nudge(&self) {
        self.sender.nudge();
    }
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
    register_owner(group, name, kind, handle.clone(), stuck)
}

fn register_owner(
    group: &mut AktorGroup,
    name: String,
    kind: AktorExecution,
    handle: Arc<dyn Control>,
    stuck: AktorStuck,
) -> ErResult<Registered, RegisterErr> {
    let (forcing, force) = watch::channel(false);
    let (served, outcome) = mpsc::unbounded_channel();
    #[cfg(any(all(feature = "tokio", not(target_family = "wasm")), feature = "bevy"))]
    let (join, joined) = oneshot::channel::<Join>();
    let admission = handle.admission();
    let kill = group.killswitch();
    #[cfg(aktor_dedicated)]
    admission.manage(kill.clone(), &name);

    let job_owner = Arc::new(JobOwner {
        starting: true.into(),
        admission: Arc::downgrade(admission),
        name: name.clone(),
        kind,
        kill,
    });
    if admission.owner.set(job_owner.clone()).is_err() {
        er_bail!(
            RegisterErr::new(AktorStartReason::SpawnFailed),
            "Actor jobs already have an owner"
        );
    }

    let cutting = job_owner.clone();
    let starting = job_owner.clone();
    let cleanup = forcing.clone();
    #[cfg(not(target_family = "wasm"))]
    let admission = admission.clone();
    let closing = handle.clone();
    let cancelled = handle;

    // A caller's waker can panic halfway through shutdown, so we catch each panic separately.
    group
        .register_owner(
            crate::group::shutdown::OwnerRegistration {
                name,
                kind,
                stuck,
                #[cfg(aktor_browser_threads)]
                release_parent: None,
            },
            Box::new(move || {
                cleanup.send_replace(false);
                contain(
                    || closing.close(),
                    &starting.kill,
                    AktorFailureSource::ApplicationTask,
                );
            }),
            Box::new(move |last_cut| {
                let cut = || {
                    contain(
                        || cancelled.admission().cut_jobs(&cutting, last_cut),
                        &cutting.kill,
                        AktorFailureSource::ApplicationTask,
                    );
                    contain(
                        || {
                            forcing.send_replace(true);
                        },
                        &cutting.kill,
                        AktorFailureSource::ApplicationTask,
                    );
                    contain(
                        || cancelled.nudge(),
                        &cutting.kill,
                        AktorFailureSource::ApplicationTask,
                    );
                };

                if last_cut {
                    contain(
                        || cancelled.admission().close(&cut),
                        &cutting.kill,
                        AktorFailureSource::ApplicationTask,
                    );
                } else {
                    cut();
                }
            }),
            None,
            Box::pin(observe(
                job_owner.clone(),
                outcome,
                #[cfg(not(target_family = "wasm"))]
                admission,
                #[cfg(any(all(feature = "tokio", not(target_family = "wasm")), feature = "bevy"))]
                joined,
            )),
        )
        .er_with(|err| err.start_reason())?;

    Ok(Registered {
        job_owner,
        force,
        served,
        #[cfg(any(all(feature = "tokio", not(target_family = "wasm")), feature = "bevy"))]
        join,
    })
}

async fn observe(
    owner: Arc<JobOwner>,
    mut outcome: mpsc::UnboundedReceiver<Served>,
    #[cfg(not(target_family = "wasm"))] admission: Arc<Admission>,
    #[cfg(any(all(feature = "tokio", not(target_family = "wasm")), feature = "bevy"))]
    joined: oneshot::Receiver<Join>,
) -> OwnerOutcome {
    let served = match outcome.recv().await {
        Some(served) => served,
        None => {
            owner.kill.retirement_publisher_lost();
            owner.kill.fail(AktorFailureInput::from_tree(er_new!(
                owner.source(crate::AktorPhase::Join),
                er_new!(ObserveErr::Stopped)
            )));
            Served {
                outcome: OwnerOutcome {
                    retirement: OwnerExit::StillRunning,
                    init: crate::InitState::Unknown,
                    ran_past_grace: false,
                },
                #[cfg(any(all(feature = "tokio", not(target_family = "wasm")), feature = "bevy"))]
                owner_lost: true,
            }
        }
    };

    #[cfg(not(target_family = "wasm"))]
    if let Err(error) = admission.wait_callbacks().await {
        owner.kill.fail(AktorFailureInput::from_tree(er_new!(
            AktorFailureSource::GroupDriver,
            error
        )));
    }

    #[cfg(any(all(feature = "tokio", not(target_family = "wasm")), feature = "bevy"))]
    if let Ok(mut join) = joined.await {
        return join.wait(&owner, served.outcome, served.owner_lost).await;
    }

    served.outcome
}

#[cfg(any(all(feature = "tokio", not(target_family = "wasm")), feature = "bevy"))]
impl Join {
    async fn wait(
        &mut self,
        owner: &JobOwner,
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
                    failed(owner, error.clone());
                    crate::group::shutdown::contain_drop(
                        error,
                        &owner.kill,
                        owner.source(crate::AktorPhase::Drop),
                    );
                }
            }
            #[cfg(feature = "bevy")]
            TaskJoin::Bevy(join) => {
                if let Err(error) = join.await
                    && !owner_lost
                {
                    failed(owner, er_new!(ObserveErr::Join, error).er_share());
                }
            }
        }

        match outcome.retirement {
            OwnerExit::StillRunning => {
                self.released.closed().await;
                outcome.retirement = OwnerExit::Terminated;
            }
            OwnerExit::EndNotStarted => self.released.closed().await,
            OwnerExit::Released | OwnerExit::LeftRunning | OwnerExit::Terminated => {}
        }

        outcome
    }
}

#[cfg(any(all(feature = "tokio", not(target_family = "wasm")), feature = "bevy"))]
fn failed(owner: &JobOwner, message: ErSharedTree<ObserveErr>) {
    owner.kill.fail(AktorFailureInput::from_tree(er_new!(
        owner.source(crate::AktorPhase::Join),
        message
    )));
}
