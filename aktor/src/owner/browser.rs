use super::{
    outcome::{report_start_failure, send_outcome, unstarted},
    *,
};
use crate::{
    AktorExecution, AktorFailureInput, AktorGroup, AktorPhase, InitState, OwnerExit, OwnerOutcome,
    group::watch,
    js::JsData,
    lock::{self, lock},
    owner_tasks::LocalWork,
    panic::{Caught, caught, drop_error, panic_report},
    queue::Admission,
    serve::{Clock, Control, Registered, Serve},
    threads::{self, Finish, Job, Lost, Parts, Place, WorkerStatus},
};
use core::sync::atomic::Ordering;

#[derive(Er)]
pub(crate) enum BrowserThreadErr {
    NoWorker(JsData),
    Trapped(JsData),
    Panicked,
}
pub(crate) fn launch(
    group: &mut AktorGroup,
    ThreadSetup {
        name,
        capacity,
        start,
        end,
        hooks,
        intervals,
    }: ThreadSetup,
) -> ErResult<Launched<BrowserThreadErr>, LaunchErr> {
    let kill = group.killswitch();
    let (handle, mailbox) = crate::queue::channel(capacity);
    let job = Arc::new(Job {
        name: name.clone(),
        app: Some(kill.app().downgrade()),
        work: None,
        place: Place::Own,
        assigned: false.into(),
        parts: lock::new(None),
    });

    let control = Arc::new(OnWorker {
        handle: handle.clone(),
        job: job.clone(),
    });
    let Registered {
        force,
        job_owner,
        served,
        ..
    } = serve::register(group, name, AktorExecution::BrowserThread, control)
        .er_with(|error| error.reason)?;

    let outcome_tx: OutcomeSender = Arc::new(lock::new(Some(served)));
    let (start_tx, started) = oneshot::channel();
    let startup: StartSender = Arc::new(lock::new(Some(start_tx)));

    let page = OnPage {
        handle: handle.clone(),
        owner: job_owner.clone(),
        finished: mailbox.finished.clone(),
        outcome_tx: outcome_tx.clone(),
        startup: startup.clone(),
    };
    let launched = Launched {
        handle: handle.clone(),
        kill,
        owner: job_owner.clone(),
        started,
    };

    let body = async move || {
        let (owner_tx, outcome_rx) = oneshot::channel();
        let owner = job_owner.clone();
        let actor = Serve::<Message, ThreadStart, ThreadEnd> {
            report: serve::Report::new(owner_tx, job_owner.clone(), mailbox.admission.clone()),
            mailbox,
            handle: Arc::downgrade(&handle),
            force,
            job_owner,
            start: start(),
            end,
            hooks,
            intervals,
            clock: Clock::Browser,
            ready: Box::new(move |started| {
                let start_tx = lock(&startup).take();
                if let Some(start_tx) = start_tx {
                    let _ = start_tx.send(Ok(started));
                }
            }),
        };
        let serving = Box::pin(serve::serve::<Message, LocalWork, _, _, _>(actor));
        let served = Caught::new(serving).await;
        let mut outcome = outcome_rx.await;
        let reusable = served.is_ok()
            && outcome.as_ref().is_ok_and(|served| {
                served.outcome.init == InitState::Ready
                    && served.outcome.retirement == OwnerExit::Released
            });
        if let Err(payload) = served {
            let panicked = er_new!(BrowserThreadErr::Panicked, panic_report(payload));
            let failure = er_new!(owner.source(AktorPhase::Runner), panicked);
            owner.kill.fail(AktorFailureInput::from_tree(failure));
        }
        if let Ok(served) = &mut outcome
            && served.outcome.retirement == OwnerExit::StillRunning
        {
            served.outcome.retirement = OwnerExit::Terminated;
        }

        (outcome_tx, outcome, reusable)
    };

    *lock(&job.parts) = Some(Parts {
        run: Box::new(move || {
            Box::pin(async move {
                let (outcome_tx, outcome, reusable) = body().await;

                Box::new(move |free: Box<dyn FnOnce(WorkerStatus)>| {
                    free(if reusable {
                        WorkerStatus::Reusable
                    } else {
                        WorkerStatus::Broken
                    });
                    if let Ok(served) = outcome {
                        send_outcome(&outcome_tx, served);
                    }
                }) as Finish
            })
        }),
        lost: Box::new(move |why, unrun| page.lost(why, unrun)),
    });

    // Shutdown may have started before we registered the job in `parts`.
    if launched.handle.admission.is_closed() {
        job.lose(Lost::Unstarted);
    } else {
        threads::launch(job);
    }

    Ok(launched)
}

type StartSender = Arc<lock::Mutex<Option<oneshot::Sender<ThreadStarted<BrowserThreadErr>>>>>;

struct OnWorker {
    handle: Arc<HandleInner<Message>>,
    job: Arc<Job>,
}
impl Control for OnWorker {
    fn admission(&self) -> &Arc<Admission> {
        &self.handle.admission
    }

    fn close(&self) {
        self.job.lose(Lost::Unstarted);
        self.handle.request_close();
    }

    fn nudge(&self) {
        self.job.lose(Lost::Unstarted);
        self.handle.sender.nudge();
    }

    fn abandon(&self, owner: &JobOwner) {
        self.handle.abandon(owner);
    }
}

struct OnPage {
    handle: Arc<HandleInner<Message>>,
    owner: Arc<JobOwner>,
    finished: watch::Sender<bool>,
    outcome_tx: OutcomeSender,
    startup: StartSender,
}
impl OnPage {
    fn lost(self, why: Lost, unrun: Option<impl Sized>) {
        let served = match why {
            Lost::Unstarted => unstarted(),
            Lost::NoWorker(error) => {
                let error = er_new!(BrowserThreadErr::NoWorker(error));
                report_start_failure(&self.owner, error.er_share());
                unstarted()
            }
            Lost::Trapped(crash) => self.trapped(crash.error.clone()),
        };

        // Report the outcome first. Dropping the unstarted job can trap this thread.
        send_outcome(&self.outcome_tx, served);
        if let Err(panics) = drop_error(unrun) {
            let failure = self.owner.source(AktorPhase::Drop).er_add(panics);
            self.owner.kill.fail(AktorFailureInput::from_tree(failure));
        }
    }

    fn trapped(&self, error: JsData) -> Served {
        let Self { handle, owner, .. } = self;
        let admission = &handle.admission;
        let starting = owner.starting.load(Ordering::Acquire);
        let in_job = handle.jobs.upgrade().is_some_and(|jobs| jobs.is_polling());
        let phase = match handle.sender.running() {
            _ if in_job => AktorPhase::Background,
            _ if starting => AktorPhase::Start,
            Some(operation) => operation.phase(),
            None if owner.in_turn.load(Ordering::Acquire) => AktorPhase::Turn,
            None if admission.is_closed() => AktorPhase::End,
            None => AktorPhase::Runner,
        };

        let error = er_new!(BrowserThreadErr::Trapped(error)).er_share();
        let failure = er_new!(owner.source(phase), error.clone());
        let delivery = owner.kill.record_loss(
            AktorFailureInput::from_tree(failure),
            starting,
            Some(&admission.lost),
            |_| {},
        );
        admission.terminal.get_or_init(|| delivery.clone());
        let start_tx = lock(&self.startup).take();
        if let Some(start_tx) = start_tx {
            let _ = start_tx.send(Err(error));
        }

        let contain = |action: &mut dyn FnMut()| {
            if let Err(panics) = caught(action) {
                let failure = owner.source(AktorPhase::Drop).er_add(panics);
                owner.kill.fail(AktorFailureInput::from_tree(failure));
            }
        };
        admission.refuse_jobs();
        contain(&mut || handle.request_close());
        for job in admission.jobs() {
            contain(&mut || job.lose(owner, &delivery));
        }
        for message in handle.sender.orphans(owner) {
            let mut message = Some(message);
            contain(&mut || {
                if let Some(message) = message.take() {
                    crate::serve::Mail::discard(message);
                }
            });
        }
        contain(&mut || {
            self.finished.send_replace(true);
        });

        Served {
            #[cfg(aktor_task)]
            owner_lost: false,
            outcome: OwnerOutcome {
                retirement: OwnerExit::Terminated,
                init: if starting {
                    InitState::Entered
                } else {
                    InitState::Ready
                },
                ran_past_grace: false,
            },
        }
    }
}
