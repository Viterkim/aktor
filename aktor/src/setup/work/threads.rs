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
    threads::{Asked, Finish, Job, LeftThere, Lost, Parts, Place},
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

pub fn thread_async(running: Running, place: Place, body: AsyncBody) -> Launcher {
    if let Place::Shared(0) = place {
        return Box::new(move || {
            let work = running.work();
            let nobody = "`workers` is 0, so there's no worker to run it";
            let trouble = er_new!(work.source(AktorAt::Start), nobody).er_at(work.caller);

            running.never_ran(body, Outcome::failed(trouble));
        });
    }

    let run: OnWorker = Box::new(move |work| Box::pin(EventLoop::new(work, body()).run()));
    launcher(running, place, run)
}

fn launcher(running: Running, place: Place, run: OnWorker) -> Launcher {
    let work = running.work().clone();
    let told = work.clone();

    // Whoever takes this out tells how the body ended. When the worker traps after that it's lost with the dead stack,
    // and `trapped` runs the `end` that the work still has.
    let parked = Arc::new(lock::new(Some((running, run))));
    let there = parked.clone();
    let parts = Parts {
        run: Box::new(move || {
            Box::pin(async move {
                let taken = lock(&there).take();
                let Some((running, run)) = taken else {
                    return Box::new(|free: Box<dyn FnOnce(LeftThere)>| free(LeftThere::Nothing))
                        as Finish;
                };
                let outcome = run(running.work().clone()).await;

                Box::new(move |free: Box<dyn FnOnce(LeftThere)>| {
                    let left = outcome.left_there();
                    running.finish_then(outcome, move |ended| {
                        free(if ended { left } else { LeftThere::Broken });
                    });
                }) as Finish
            })
        }),
        lost: Box::new(move |lost, _| {
            let taken = lock(&parked).take();
            let Some((running, run)) = taken else {
                match lost {
                    Lost::Trapped(error) | Lost::NoWorker(error) => told.trapped(error),
                    Lost::Unstarted => {}
                }
                return;
            };

            let error = match lost {
                Lost::Unstarted => return running.never_ran(run, Outcome::unstarted()),
                Lost::NoWorker(error) => ThreadErr::NoWorker(error),
                Lost::Trapped(error) => ThreadErr::Trapped(error),
            };
            let trouble = er_new!(told.source(AktorAt::Start), error).er_at(told.caller);
            running.never_ran(run, Outcome::failed(trouble));
        }),
    };

    let app = match work.group() {
        // A save from a runner that closes with its app moves to the app in a moment.
        Some(kill) => kill.closing_app().unwrap_or_else(|| kill.app()).downgrade(),
        None => work.weak_group(),
    };
    let late = work.clone();
    let asked = Asked::new(Arc::new(Job {
        name: work.name.clone(),
        app: Some(app),
        work: Some(work),
        place,
        given: false.into(),
        parts: lock::new(Some(parts)),
    }));
    Box::new(move || {
        if late.is_too_late() {
            asked.refuse();
        } else {
            asked.launch();
        }
    })
}
