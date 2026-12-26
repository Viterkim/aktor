use super::{
    last_word::{last_word, never_entered, refuse},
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
    threads::{self, Finish, Job, LeftThere, Lost, Parts, Place},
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
        stuck,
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
        given: false.into(),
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
    } = serve::register(group, name, AktorExecution::BrowserThread, control, stuck)
        .er_with(|error| error.reason)?;

    let told: LastWord = Arc::new(lock::new(Some(served)));
    let (tell, started) = oneshot::channel();

    let page = OnPage {
        handle: handle.clone(),
        owner: job_owner.clone(),
        finished: mailbox.finished.clone(),
        told: told.clone(),
    };
    let launched = Launched {
        handle: handle.clone(),
        kill,
        owner: job_owner.clone(),
        started,
    };

    let body = async move || {
        let (owner_served, thread_served) = oneshot::channel();
        let owner = job_owner.clone();
        let kill = job_owner.kill.clone();
        let actor = Serve::<Message, ThreadStart, ThreadEnd> {
            report: serve::Report::new(owner_served, job_owner.clone(), mailbox.admission.clone()),
            mailbox,
            handle: Arc::downgrade(&handle),
            force,
            job_owner,
            start: start(),
            end,
            hooks,
            intervals,
            stuck,
            clock: Clock::Browser,
            ready: Box::new(move |started| {
                let _ = tell.send(Ok(started));
            }),
        };
        let serving = Box::pin(serve::serve::<Message, LocalWork, _, _, _>(actor));
        let served = Caught::new(kill.polled(serving)).await;
        let mut told_us = thread_served.await;
        let went_well = served.is_ok()
            && told_us.as_ref().is_ok_and(|served| {
                served.outcome.init == InitState::Ready
                    && served.outcome.retirement == OwnerExit::Released
            });
        if let Err(payload) = served {
            let panicked = er_new!(BrowserThreadErr::Panicked, panic_report(payload));
            let failure = er_new!(owner.source(AktorPhase::Runner), panicked);
            owner.kill.fail(AktorFailureInput::from_tree(failure));
        }
        // After a panic it still says `StillRunning`. On desktop the join corrects that, but here the worker is back so
        // the actor is gone.
        if let Ok(served) = &mut told_us
            && served.outcome.retirement == OwnerExit::StillRunning
        {
            served.outcome.retirement = OwnerExit::Terminated;
        }

        (told, told_us, went_well)
    };

    *lock(&job.parts) = Some(Parts {
        run: Box::new(move || {
            Box::pin(async move {
                let (told, told_us, went_well) = body().await;

                Box::new(move |free: Box<dyn FnOnce(LeftThere)>| {
                    free(if went_well {
                        LeftThere::Nothing
                    } else {
                        LeftThere::Broken
                    });
                    if let Ok(served) = told_us {
                        last_word(&told, served);
                    }
                }) as Finish
            })
        }),
        lost: Box::new(move |why, unrun| page.lost(why, unrun)),
    });

    // Another thread can have closed it before `parts` was in there, and that close had nothing to lose yet.
    if launched.handle.admission.is_closed() {
        job.lose(Lost::Unstarted);
    } else {
        threads::launch(job);
    }

    Ok(launched)
}

/// A worker that's still loading doesn't hear a stop, so a close takes its job away.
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

    fn left_behind(&self, owner: &JobOwner) {
        self.handle.left_behind(owner);
    }
}

/// For when the worker never came or trapped. The actor's own cleanup is lost with its stack then.
struct OnPage {
    handle: Arc<HandleInner<Message>>,
    owner: Arc<JobOwner>,
    finished: watch::Sender<bool>,
    told: LastWord,
}
impl OnPage {
    fn lost(self, why: Lost, unrun: Option<impl Sized>) {
        let served = match why {
            Lost::Unstarted => never_entered(),
            Lost::NoWorker(error) => {
                let error = er_new!(BrowserThreadErr::NoWorker(error));
                refuse(&self.owner, error.er_share());
                never_entered()
            }
            Lost::Trapped(error) => self.trapped(error),
        };

        // Say how it ended first. Dropping what never ran can trap this thread, and then nobody else says it.
        last_word(&self.told, served);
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

        let failure = er_new!(owner.source(phase), BrowserThreadErr::Trapped(error));
        let delivery = owner.kill.record_loss(
            AktorFailureInput::from_tree(failure),
            starting,
            Some(&admission.lost),
            |_| {},
        );
        admission.terminal.get_or_init(|| delivery.clone());

        // Somebody else's waker or input can panic in each of these, and without unwinding that traps this thread too.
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
