#[cfg(aktor_tokio)]
use super::event_loop::EventLoop;
use super::{
    call::call,
    running::{Outcome, Running},
    *,
};
#[cfg(aktor_tokio)]
use crate::executor::Driver;
use crate::{
    AktorAt,
    executor::{BuildRuntimeErr, aktor_block_on},
    lock::{self, lock},
    slot::native::Parker,
};
#[cfg(aktor_tokio)]
use core::{future::Future, pin::Pin};
use er::*;
use std::thread::Builder;
#[cfg(aktor_tokio)]
use tokio::runtime::Handle;

#[derive(Er)]
struct StartThreadErr;

#[cfg(aktor_tokio)]
type SendBody = Pin<Box<dyn Future<Output = Returned> + Send>>;

type OnThread = Box<dyn FnOnce(ErResult<(), StartThreadErr>) + Send>;

fn start_thread(work: &Arc<Work>, run: OnThread) {
    // A thread that doesn't start drops its closure, and we still need this one to tell why.
    let parked = Arc::new(lock::new(Some(run)));
    let there = parked.clone();
    let on_it = work.clone();
    // Locked until the thread is in there. A short work is over before `spawn` returns, and whoever joins it has to
    // find its thread.
    let mut threads = lock(&work.threads);
    let started = Builder::new()
        .name(work.name.replace('\0', "\u{fffd}"))
        .spawn(move || {
            let _own = on_it.has_thread();
            let run = lock(&there).take();
            drop(there);
            if let Some(run) = run {
                run(Ok(()));
            }
        })
        .er::<StartThreadErr>(());

    match started {
        Ok(thread) => threads.push(thread),
        Err(error) => {
            drop(threads);
            let run = lock(&parked).take();
            if let Some(run) = run {
                run(Err(error));
            }
        }
    }
}

fn prepare<Ready>(
    work: &Arc<Work>,
    started: ErResult<(), StartThreadErr>,
    prepare: impl FnOnce() -> ErResult<Ready, BuildRuntimeErr>,
) -> Result<Ready, Box<Outcome>> {
    let ready = match started {
        Ok(()) if work.stopped_early() => return Err(Box::new(Outcome::unstarted())),
        Ok(()) => prepare().er(()),
        Err(error) => Err(error),
    };

    match ready {
        Ok(ready) => Ok(ready),
        Err(error) => {
            let trouble = er_new!(work.source(AktorAt::Start), error).er_at(work.caller);
            Err(Box::new(Outcome::failed(trouble)))
        }
    }
}

pub fn thread(running: Running, body: ThreadBody) -> Launcher {
    Box::new(move || {
        if running.work().is_too_late() {
            return running.never_ran(body, Outcome::unstarted());
        }

        let work = running.work().clone();
        let run = move |started| {
            let ready = prepare(running.work(), started, || Parker::prepare().er(()));
            if let Err(outcome) = ready {
                return running.never_ran(body, *outcome);
            }

            let outcome = call(running.work(), body);
            aktor_block_on(running.work().callbacks_done());
            running.finish(outcome);
        };

        start_thread(&work, Box::new(run));
    })
}

#[cfg(aktor_tokio)]
pub fn thread_async(running: Running, runtime: Option<Handle>, body: AsyncBody) -> Launcher {
    Box::new(move || {
        if running.work().is_too_late() {
            return running.never_ran(body, Outcome::unstarted());
        }

        let work = running.work().clone();
        let run = move |started| {
            // So an `end` can start the next one on the same runtime.
            let _inside = runtime.as_ref().map(Handle::enter);
            let ready = prepare(running.work(), started, || match &runtime {
                Some(runtime) => Driver::on(runtime.clone()),
                None => Driver::new(crate::owner::ThreadBackend::Tokio),
            });
            let driver = match ready {
                Ok(driver) => driver,
                Err(outcome) => return running.never_ran(body, *outcome),
            };

            let work = running.work().clone();
            let outcome = driver.block_on(async move { EventLoop::new(work, body()).run().await });
            // Tasks the body spawned on its runtime can hold what it had, so they have to be gone before `end` runs.
            let left = driver.lets_go();
            lock(&running.work().threads).extend(left);
            running.finish(outcome);
        };

        start_thread(&work, Box::new(run));
    })
}

#[cfg(aktor_tokio)]
pub fn task(running: Running, runtime: Handle, body: SendBody) -> Launcher {
    Box::new(move || {
        let work = running.work().clone();
        let body = EventLoop::new(work.clone(), body);

        // Fields drop in order. When nobody runs this the body has to go first, because dropping `running` runs `end`.
        let parked = Arc::new(lock::new(Some((body, running))));
        if !work.is_cut() {
            let there = parked.clone();
            drop(runtime.spawn(async move {
                let task = lock(&there).take();
                drop(there);
                if let Some((body, running)) = task {
                    let outcome = body.run().await;
                    running.finish(outcome);
                }
            }));
        }

        // A runtime that's shut down dropped its half in `spawn` already.
        let left = Arc::into_inner(parked).and_then(|parked| parked.into_inner());
        let Some((body, running)) = left else {
            return;
        };
        let work = running.work();
        let outcome = if work.is_cut() {
            Outcome::unstarted()
        } else {
            let gone = "its tokio runtime was shut down already";
            let trouble = er_new!(work.source(AktorAt::Start), gone);
            Outcome::failed(trouble.er_at(work.caller))
        };
        let _inside = runtime.enter();
        running.never_ran(body.unstarted(), outcome);
    })
}
