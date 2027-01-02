use super::*;
use crate::{
    AktorFailureInput, AktorGroup, AktorStartReason, OwnerExit,
    group::Owned,
    queue::{Admission, Phase},
};

pub(crate) struct Registered {
    pub job_owner: Arc<JobOwner>,
    pub force: watch::Receiver<bool>,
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
    fn abandon(&self, owner: &JobOwner);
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

    fn abandon(&self, owner: &JobOwner) {
        self.sender.abandon(owner);
        self.admission.notify_sessions(Phase::Abandoned);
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
) -> ErResult<Registered, RegisterErr> {
    let admission = handle.admission();
    let (forcing, force) = watch::channel(false);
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
            crate::group::shutdown::OwnerRegistration { name, kind },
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
    forcing: watch::Sender<bool>,
}
impl Owned for Closes {
    fn jobs(&self, name: &str) -> Vec<crate::AktorRunning> {
        self.handle
            .admission()
            .jobs()
            .into_iter()
            .filter_map(|job| job.running(name))
            .collect()
    }

    fn quitting(&self) {
        for job in self.handle.admission().jobs() {
            job.stop_cuttable(&self.owner);
        }
    }

    fn jobs_gone(&self) -> Option<crate::group::CloseFuture<()>> {
        let jobs = self.handle.admission().jobs();
        if jobs.is_empty() {
            return None;
        }

        Some(Box::pin(async move {
            for job in jobs {
                job.gone().await;
            }
        }))
    }

    fn leave_jobs(&self) {
        for job in self.handle.admission().jobs() {
            job.leave(&self.owner);
        }
    }

    fn close(&self) {
        self.forcing
            .send_catching(false, |payload| self.owner.caught(payload));
        self.handle.close();
    }

    fn cut(&self) -> bool {
        let admission = self.handle.admission();

        #[cfg(not(target_family = "wasm"))]
        if admission.callbacks_pending() {
            let source = self.owner.source(crate::AktorPhase::Background);
            self.owner.kill.fail(AktorFailureInput {
                tree: er_new!(
                    source,
                    "an `on_stop` callback was still running at the shutdown deadline"
                ),
                uncounted: Some(crate::Uncounted::WhileClosing),
                known: None,
            });
        }

        admission.close(&|| {
            self.handle.abandon(&self.owner);
            admission.cut_jobs(&self.owner);
            self.forcing
                .send_catching(true, |payload| self.owner.caught(payload));
            self.handle.nudge();
        });
        false
    }
}

async fn observe(
    owner: Arc<JobOwner>,
    outcome: oneshot::Receiver<Served>,
    #[cfg(not(target_family = "wasm"))] admission: Arc<Admission>,
    #[cfg(aktor_task)] joined: oneshot::Receiver<Join>,
) -> OwnerOutcome {
    #[cfg(aktor_task)]
    let task_result = match joined.await {
        Ok(mut join) => {
            let error = join.task.join_error().await;
            Some((join, error))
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
    if let Some((mut join, error)) = task_result {
        if let Some((error, cancelled)) = error
            && !(cancelled && served.owner_lost)
        {
            let failure = er_new!(owner.source(crate::AktorPhase::Join), error.clone());
            owner.kill.fail(AktorFailureInput::from_tree(failure));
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
type JoinFailure = (ErSharedTree<ObserveErr>, bool);

#[cfg(aktor_task)]
impl TaskJoin {
    async fn join_error(&mut self) -> Option<JoinFailure> {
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
