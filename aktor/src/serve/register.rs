use super::*;
use crate::{
    AktorFailureInput, AktorGroup, AktorStartReason, OwnerExit, group::Owned, queue::Admission,
};

pub(crate) struct Registered {
    pub job_owner: Arc<JobOwner>,
    pub force: watch::Receiver<Option<Cut>>,
    pub served: oneshot::Sender<Served>,
    #[cfg(aktor_task)]
    pub join: oneshot::Sender<Join>,
}

#[cfg(aktor_task)]
pub struct Join {
    pub task: TaskJoin,
    pub released: oneshot::Sender<()>,
}

#[cfg(aktor_task)]
pub enum TaskJoin {
    #[cfg(aktor_tokio)]
    Tokio(tokio::task::JoinHandle<()>),
    #[cfg(feature = "bevy")]
    Bevy(oneshot::Receiver<()>),
}

#[derive(Er)]
enum ObserveErr {
    Stopped,
    #[cfg(aktor_task)]
    Join,
}

pub trait Control: Send + Sync {
    fn admission(&self) -> &Arc<Admission>;
    fn close(&self);
    fn nudge(&self);
    fn left_behind(&self, owner: &JobOwner);
}
impl<M: Mail + Send> Control for HandleInner<M> {
    fn admission(&self) -> &Arc<Admission> {
        &self.admission
    }

    fn close(&self) {
        self.request_close();
    }

    fn nudge(&self) {
        self.sender.nudge();
    }

    fn left_behind(&self, owner: &JobOwner) {
        self.sender.left_behind(owner);
        self.admission.left_behind();
    }
}

#[derive(Er)]
pub(crate) struct RegisterErr {
    pub reason: AktorStartReason,
}

pub(crate) fn register(
    group: &mut AktorGroup,
    name: String,
    kind: AktorExecution,
    handle: Arc<dyn Control>,
    stuck: AktorStuck,
) -> ErResult<Registered, RegisterErr> {
    let admission = handle.admission();
    let (forcing, force) = watch::channel(None);
    let (served, outcome) = oneshot::channel();
    #[cfg(aktor_task)]
    let (join, joined) = oneshot::channel::<Join>();
    let kill = group.killswitch();
    let job_owner = Arc::new(JobOwner {
        starting: true.into(),
        #[cfg(aktor_browser_threads)]
        in_turn: false.into(),
        admission: Arc::downgrade(admission),
        name: name.clone(),
        kind,
        turns: kill.turns(),
        #[cfg(aktor_threads)]
        in_runner: kill.is_runner(),
        kill,
    });
    if admission.owner.set(job_owner.clone()).is_err() {
        er_bail!(
            |_| AktorStartReason::SpawnFailed,
            "Actor jobs already have an owner"
        );
    }

    #[cfg(not(target_family = "wasm"))]
    let admission = admission.clone();

    group
        .register_owner(
            crate::group::shutdown::OwnerRegistration { name, kind, stuck },
            Box::new(Closes {
                owner: job_owner.clone(),
                handle,
                forcing,
            }),
            observe(
                job_owner.clone(),
                outcome,
                #[cfg(not(target_family = "wasm"))]
                admission,
                #[cfg(aktor_task)]
                joined,
            ),
        )
        .er_with(|err| err.start_reason())?;

    Ok(Registered {
        job_owner,
        force,
        served,
        #[cfg(aktor_task)]
        join,
    })
}

struct Closes {
    owner: Arc<JobOwner>,
    handle: Arc<dyn Control>,
    forcing: watch::Sender<Option<Cut>>,
}
impl Owned for Closes {
    fn close(&self) {
        self.forcing
            .send_catching(None, |payload| self.owner.caught(payload));
        self.handle.close();
    }

    fn cut(&self, cut: Cut) {
        let last_cut = cut == Cut::Last;
        let reach = || {
            self.handle.admission().cut_jobs(&self.owner, last_cut);
            self.forcing
                .send_catching(Some(cut), |payload| self.owner.caught(payload));
            self.handle.nudge();
        };

        if last_cut {
            self.handle.admission().close(&reach);
        } else {
            reach();
        }
    }

    fn left_behind(&self) {
        self.handle.left_behind(&self.owner);
    }
}

async fn observe(
    owner: Arc<JobOwner>,
    outcome: oneshot::Receiver<Served>,
    #[cfg(not(target_family = "wasm"))] admission: Arc<Admission>,
    #[cfg(aktor_task)] joined: oneshot::Receiver<Join>,
) -> OwnerOutcome {
    #[cfg(aktor_task)]
    let ended = match joined.await {
        Ok(mut join) => {
            let ended = join.task.ends().await;
            Some((join, ended))
        }
        Err(_) => None,
    };

    let served = match outcome.await {
        Ok(served) => served,
        Err(_) => {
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
                #[cfg(aktor_task)]
                owner_lost: true,
            }
        }
    };

    #[cfg(not(target_family = "wasm"))]
    admission.callbacks_done().await;

    #[cfg(aktor_task)]
    if let Some((mut join, ended)) = ended {
        if let Some((error, runtime_gone)) = ended
            && !(runtime_gone && served.owner_lost)
        {
            failed(&owner, error.clone());
            crate::group::shutdown::contain_drop(
                error,
                &owner.kill,
                owner.source(crate::AktorPhase::Drop),
            );
        }
        return join.released(served.outcome).await;
    }

    served.outcome
}

#[cfg(aktor_task)]
type EndedBadly = (ErSharedTree<ObserveErr>, bool);

#[cfg(aktor_task)]
impl TaskJoin {
    async fn ends(&mut self) -> Option<EndedBadly> {
        match self {
            #[cfg(aktor_tokio)]
            Self::Tokio(join) => {
                let error = join.await.err()?;
                let cancelled = error.is_cancelled();
                Some((er_new!(ObserveErr::Join, error).er_share(), cancelled))
            }
            #[cfg(feature = "bevy")]
            Self::Bevy(join) => {
                let error = join.await.err()?;
                Some((er_new!(ObserveErr::Join, error).er_share(), true))
            }
        }
    }
}

#[cfg(aktor_task)]
impl Join {
    async fn released(&mut self, mut outcome: OwnerOutcome) -> OwnerOutcome {
        match outcome.retirement {
            OwnerExit::StillRunning => {
                self.released.closed().await;
                outcome.retirement = OwnerExit::Terminated;
            }
            OwnerExit::EndNotStarted => self.released.closed().await,
            OwnerExit::Released
            | OwnerExit::LeftRunning
            | OwnerExit::LeftRunningBeforeEnd
            | OwnerExit::Terminated => {}
        }

        outcome
    }
}

#[cfg(aktor_task)]
fn failed(owner: &JobOwner, message: ErSharedTree<ObserveErr>) {
    owner.kill.fail(AktorFailureInput::from_tree(er_new!(
        owner.source(crate::AktorPhase::Join),
        message
    )));
}
