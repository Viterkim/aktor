use super::{
    call::call,
    event_loop::EventLoop,
    running::{Outcome, Running},
    *,
};
use crate::{
    AktorAt,
    js::JsData,
    lock::{self, lock},
    threads::{Finish, Job, Lost, Parts, PendingJob, Place, WorkerStatus},
};
use er::*;

#[derive(Er)]
pub enum ThreadErr {
    NoWorker(JsData),
    Trapped(JsData),
}

type OnWorker = Box<dyn FnOnce(Arc<Work>) -> LocalFuture<'static, Outcome> + Send>;

pub fn thread(running: Running, body: ThreadBody) -> Launcher {
    let run = move |work| -> LocalFuture<'static, _> { Box::pin(async move { call(&work, body) }) };

    launcher(running, Place::Own, Box::new(run))
}

pub fn pooled_async(running: Running, body: AsyncBody) -> Launcher {
    thread_async(running, Place::Task, body)
}

pub fn thread_async(running: Running, place: Place, body: AsyncBody) -> Launcher {
    if let Place::Shared(0) = place {
        return Box::new(move || {
            let work = running.work();
            let message = "`workers` is 0. A shared task needs at least one Web Worker";
            let failure = er_new!(work.source(AktorAt::Start), message).er_at(work.caller);

            running.never_ran(body, Outcome::failed(failure));
        });
    }

    let run: OnWorker = Box::new(move |work| Box::pin(EventLoop::new(work, body()).run()));
    launcher(running, place, run)
}

fn launcher(running: Running, place: Place, run: OnWorker) -> Launcher {
    let work = running.work().clone();
    let lost_work = work.clone();

    let parked = Arc::new(lock::new(Some((running, run))));
    let job = parked.clone();
    let parts = Parts {
        run: Box::new(move || {
            Box::pin(async move {
                let taken = lock(&job).take();
                let Some((running, run)) = taken else {
                    return Box::new(|free: Box<dyn FnOnce(WorkerStatus)>| {
                        free(WorkerStatus::Reusable)
                    }) as Finish;
                };
                let outcome = run(running.work().clone()).await;

                Box::new(move |free: Box<dyn FnOnce(WorkerStatus)>| {
                    let status = outcome.worker_status();
                    running.finish_then(outcome, move |ended| {
                        free(if ended { status } else { WorkerStatus::Broken });
                    });
                }) as Finish
            })
        }),
        lost: Box::new(move |lost, _| {
            let taken = lock(&parked).take();
            let Some((running, run)) = taken else {
                match lost {
                    Lost::Trapped(crash) => lost_work.trapped(crash.report(&lost_work)),
                    Lost::NoWorker(error) => lost_work.trapped(error),
                    Lost::Unstarted => {}
                }
                return;
            };

            let error = match lost {
                Lost::Unstarted => return running.never_ran(run, Outcome::unstarted()),
                Lost::NoWorker(error) => ThreadErr::NoWorker(error),
                Lost::Trapped(crash) => ThreadErr::Trapped(crash.report(&lost_work)),
            };
            let failure = er_new!(lost_work.source(AktorAt::Start), error).er_at(lost_work.caller);
            running.never_ran(run, Outcome::failed(failure));
        }),
    };

    let app = match work.group() {
        Some(kill) => Some(kill.closing_app().unwrap_or_else(|| kill.app()).downgrade()),
        None => work.weak_group(),
    };
    let pending = PendingJob::new(Arc::new(Job {
        name: work.name.clone(),
        app,
        work: Some(work.clone()),
        place,
        assigned: false.into(),
        parts: lock::new(Some(parts)),
    }));
    Box::new(move || {
        if work.owner_closed() {
            pending.refuse();
        } else {
            pending.launch();
        }
    })
}
