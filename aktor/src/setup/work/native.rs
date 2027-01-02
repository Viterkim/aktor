use super::event_loop::EventLoop;
use super::{
    call::call,
    running::{Ended, Outcome, Running, WorkCut},
    *,
};
#[cfg(aktor_tokio)]
use crate::executor::Driver;
use crate::{
    AktorAt, AktorRuntime, AktorTaskTiming,
    executor::{BuildRuntimeErr, aktor_block_on},
    lock::{self, lock},
    slot::native::Parker,
};
use core::{
    future::Future,
    pin::Pin,
    task::{Context, Poll, Waker},
    time::Duration,
};
use er::*;
use std::{task::Wake, thread::Builder, time::Instant};
#[cfg(aktor_tokio)]
use tokio::runtime::Handle;

#[derive(Er)]
struct StartThreadErr;

type SendBody = Pin<Box<dyn Future<Output = Returned> + Send>>;

type OnThread = Box<dyn FnOnce(ErResult<(), StartThreadErr>) + Send>;

fn start_thread(work: &Arc<Work>, run: OnThread) {
    let parked = Arc::new(lock::new(Some(run)));
    let callback = parked.clone();
    let thread_work = work.clone();

    // A short job can finish before `spawn` returns. Block the join until we store the handle.
    let mut threads = lock(&work.threads);
    let started = Builder::new()
        .name(work.name.replace('\0', "\u{fffd}"))
        .spawn(move || {
            let _thread = thread_work.enter_thread();
            let run = lock(&callback).take();
            drop(callback);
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
            let failure = er_new!(work.source(AktorAt::Start), error).er_at(work.caller);
            Err(Box::new(Outcome::failed(failure)))
        }
    }
}

impl AktorRuntime {
    pub(crate) fn with_task_runtime<T>(&self, run: impl FnOnce() -> T) -> T {
        #[cfg(aktor_tokio)]
        let _guard = match self {
            Self::Std => None,
            Self::Tokio(handle) => Some(handle.enter()),
        };

        run()
    }
}

impl AktorWorkHandle {
    pub fn task_timing(&self) -> Option<AktorTaskTiming> {
        self.work.task_timing()
    }
}
impl<T, E> AktorAnswer<T, E> {
    pub fn task_timing(&self) -> Option<AktorTaskTiming> {
        match &self.0 {
            From::Work(answer) => answer.answer.work.task_timing(),
            From::Job(_) => None,
        }
    }
}

type Active = EventLoop<SendBody>;

struct Resume {
    app: crate::group::WeakKill,
    state: Mutex<Waiting>,
}

#[derive(Default)]
struct Waiting {
    parked: Option<(Active, Running)>,
    woken: bool,
}

impl Resume {
    fn queue(self: Arc<Self>, future: Active, running: Running) {
        let app = self.app.upgrade();
        let task = NativeTask {
            queued_at: None,
            future,
            resume: self,
            running,
        };
        if let Some(app) = app {
            app.enqueue_task(task);
        } else {
            // The thread waking this task can be the one enforcing the shutdown deadline.
            let _ = crate::group::start_reaper(move || {
                task.reject(std::io::ErrorKind::Interrupted.into());
            });
        }
    }

    fn park(self: Arc<Self>, future: Active, running: Running, slow: bool) {
        let mut state = lock(&self.state);
        // A quick poll gets the task out again if the OS just took the core away.
        running.work().slow_poll(slow);

        if !state.woken {
            state.parked = Some((future, running));
            return;
        }
        drop(state);
        self.queue(future, running);
    }
}

impl Wake for Resume {
    fn wake(self: Arc<Self>) {
        let mut state = lock(&self.state);
        let Some((future, running)) = state.parked.take() else {
            // A wake during poll counts even if the future hasn't returned Pending yet.
            state.woken = true;
            return;
        };
        drop(state);
        self.queue(future, running);
    }
}

pub(crate) struct NativeTask {
    pub(crate) queued_at: Option<Instant>,
    future: Active,
    resume: Arc<Resume>,
    running: Running,
}
impl NativeTask {
    pub fn work(&self) -> &Arc<Work> {
        self.running.work()
    }

    pub fn reject(self, error: std::io::Error) {
        let work = self.work();
        let outcome = if work.has_run() && error.kind() == std::io::ErrorKind::Interrupted {
            Outcome::new(Ended::Cut(WorkCut::after_start(work.at_stop)))
        } else if work.is_cut() {
            Outcome::unstarted()
        } else {
            let failure = er_new!(work.source(AktorAt::Start), error);
            Outcome::failed(failure.er_at(work.caller))
        };

        self.running.never_ran(self.future, outcome);
    }

    pub async fn run(mut self, release: impl FnOnce()) -> bool {
        let work = self.running.work();
        lock(&self.resume.state).woken = false;
        let waker = Waker::from(self.resume.clone());
        let start = Instant::now();
        let poll = work.task_poll(start, || {
            Pin::new(&mut self.future).poll(&mut Context::from_waker(&waker))
        });

        let ended = match poll {
            Poll::Ready(ended) => ended,
            Poll::Pending => {
                release();
                self.resume.park(
                    self.future,
                    self.running,
                    start.elapsed() >= Duration::from_millis(4),
                );
                return true;
            }
        };

        let outcome = self.future.finish(ended).await;
        let mut reusable = outcome.reusable();
        self.running.finish_then(outcome, |ok| reusable &= ok);
        reusable
    }
}

pub fn pooled(running: Running, body: SendBody) -> Launcher {
    Box::new(move || {
        let work = running.work().clone();
        let Some(owner) = work.group().filter(|_| !work.owner_closed()) else {
            return running.never_ran(body, Outcome::unstarted());
        };
        let resume = Arc::new(Resume {
            app: owner.app().downgrade(),
            state: Default::default(),
        });
        work.queued();
        let future = EventLoop::new(work, body);
        resume.queue(future, running);
    })
}

pub fn dedicated_async(running: Running, body: AsyncBody) -> Launcher {
    let runtime = task_runtime(&running);
    launch_thread(running, runtime, body, |work, body| {
        aktor_block_on(EventLoop::new(work.clone(), body()).run())
    })
}

pub fn dedicated(running: Running, body: ThreadBody) -> Launcher {
    let runtime = task_runtime(&running);
    launch_thread(running, runtime, body, run_plain)
}

fn task_runtime(running: &Running) -> AktorRuntime {
    running
        .work()
        .group()
        .map(|owner| owner.task_runtime())
        .unwrap_or_default()
}

fn run_plain(work: &Arc<Work>, body: ThreadBody) -> Outcome {
    let outcome = call(work, body);
    aktor_block_on(work.finish_callbacks());
    outcome
}

pub fn thread(running: Running, body: ThreadBody) -> Launcher {
    launch_thread(running, AktorRuntime::Std, body, run_plain)
}

fn launch_thread<B: Send + 'static>(
    running: Running,
    runtime: AktorRuntime,
    body: B,
    run: fn(&Arc<Work>, B) -> Outcome,
) -> Launcher {
    Box::new(move || {
        if running.work().owner_closed() {
            return running.never_ran(body, Outcome::unstarted());
        }

        let work = running.work().clone();
        let start = move |started| {
            runtime.with_task_runtime(|| {
                let ready = prepare(running.work(), started, || Parker::prepare().er(()));
                if let Err(outcome) = ready {
                    return running.never_ran(body, *outcome);
                }

                let outcome = run(running.work(), body);
                running.finish(outcome);
            })
        };
        start_thread(&work, Box::new(start));
    })
}

#[cfg(aktor_tokio)]
pub fn thread_async(running: Running, runtime: Option<Handle>, body: AsyncBody) -> Launcher {
    Box::new(move || {
        if running.work().owner_closed() {
            return running.never_ran(body, Outcome::unstarted());
        }

        let work = running.work().clone();
        let run = move |started| {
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

            // Drop tasks on our runtime before `end` because the tasks may still hold the device.
            let runtime_thread = driver.shutdown_runtime();
            lock(&running.work().threads).extend(runtime_thread);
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

        // Drop the body first. Dropping `running` calls `end` even if the task never starts.
        let parked = Arc::new(lock::new(Some((body, running))));
        if !work.is_cut() {
            let pending = parked.clone();
            drop(runtime.spawn(async move {
                let task = lock(&pending).take();
                drop(pending);
                if let Some((body, running)) = task {
                    let outcome = body.run().await;
                    running.finish(outcome);
                }
            }));
        }

        let unstarted = Arc::into_inner(parked).and_then(|parked| parked.into_inner());
        let Some((body, running)) = unstarted else {
            return;
        };
        let work = running.work();
        let outcome = if work.is_cut() {
            Outcome::unstarted()
        } else {
            let message = "the Tokio runtime shut down before the task started";
            let failure = er_new!(work.source(AktorAt::Start), message);
            Outcome::failed(failure.er_at(work.caller))
        };
        let _inside = runtime.enter();
        running.never_ran(body.unstarted(), outcome);
    })
}
