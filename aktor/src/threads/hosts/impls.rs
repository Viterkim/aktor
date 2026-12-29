use super::*;
use crate::{
    panic::{caught, lines},
    report::{Verdict, report_to_open_app},
    threads::impls::{cancel_on_stop, next_id, open, reject_later},
    timeout::browser_sleep,
};
use core::{cell::Cell, pin::pin, time::Duration};
use futures_util::future::{Either, select};
use wasm_bindgen_futures::spawn_local;

const IDLE: Duration = Duration::from_secs(30);

pub fn try_enqueue(job: &Arc<Job>, workers: usize) {
    let Some(app) = job.app.as_ref().and_then(WeakKill::upgrade) else {
        return;
    };

    while let Some(host) = app.find_host(workers, || None) {
        if !host.is_ready() || host.try_assign(job) {
            return;
        }
    }
}

pub fn enqueue(job: Arc<Job>, workers: usize) {
    let stopped = job.work.as_ref().is_some_and(|work| work.is_cut());
    let app = job.app.as_ref().filter(|_| !stopped);
    let Some(app) = app.and_then(WeakKill::upgrade) else {
        reject_later(job);
        return;
    };

    loop {
        let mut new = None;
        let host = app.find_host(workers, || {
            let host = Arc::new(Host {
                app: app.downgrade(),
                sleeper: Sleeper::default(),
                state: lock::new(HostState::default()),
            });
            new = Some(host.clone());
            Some(host)
        });

        let assigned = host.is_some_and(|host| host.try_assign(&job));
        if let Some(host) = new {
            open(host.job());
        }
        if assigned {
            cancel_on_stop(job);
            return;
        }
    }
}

impl Host {
    pub fn accepts_jobs(&self) -> bool {
        let state = self.state.guard();
        !state.retiring && !state.closed
    }

    pub fn is_closed(&self) -> bool {
        self.state.guard().closed
    }

    pub fn load(&self) -> usize {
        self.state.guard().load()
    }

    fn is_ready(&self) -> bool {
        self.state.guard().ready
    }

    pub fn wake(&self) {
        self.sleeper.notify();
    }

    fn try_assign(&self, job: &Arc<Job>) -> bool {
        {
            let mut state = self.state.guard();
            if state.closed {
                return false;
            }
            job.assigned.store(true, Ordering::Release);
            state.next.push_back(job.clone());
        }

        self.wake();
        true
    }

    fn job(self: Arc<Self>) -> Arc<Job> {
        let app = self.app.clone();
        let host = self.clone();
        let parts = Parts {
            run: Box::new(move || {
                Box::pin(async move {
                    let status = self.serve().await;
                    Box::new(move |release: Box<dyn FnOnce(WorkerStatus)>| release(status))
                        as Finish
                })
            }),
            lost: Box::new(move |lost, _| host.lost(lost)),
        };

        Arc::new(Job {
            name: "aktor tasks".into(),
            app: Some(app),
            work: None,
            place: Place::Own,
            assigned: AtomicBool::new(false),
            parts: lock::new(Some(parts)),
        })
    }

    async fn serve(self: &Arc<Self>) -> WorkerStatus {
        self.state.guard().ready = true;
        let status = Rc::new(Cell::new(WorkerStatus::Reusable));

        loop {
            let armed = self.sleeper.arm();
            let next = self.state.guard().next.pop_front();
            if let Some(job) = next {
                self.start(job, &status);
                continue;
            }

            if self.close_if_idle(false) {
                break;
            }
            if self.load() != 0 {
                armed.next().await;
                continue;
            }

            let idle = {
                let (notified, timeout) = (pin!(armed.next()), pin!(browser_sleep(IDLE)));
                match select(notified, timeout).await {
                    Either::Left(_) => false,
                    Either::Right(_) => true,
                }
            };
            if self.close_if_idle(idle) {
                break;
            }
        }
        status.get()
    }

    // Close under the same lock as `try_assign`, or a new task can get stranded.
    fn close_if_idle(&self, idle: bool) -> bool {
        let closing = idle || self.app.upgrade().is_none_or(|app| app.is_stopping());

        let mut state = self.state.guard();
        let close = state.load() == 0 && (closing || state.retiring);
        state.closed |= close;
        close
    }

    fn start(self: &Arc<Self>, job: Arc<Job>, status: &Rc<Cell<WorkerStatus>>) {
        let id = next_id();
        self.state
            .guard()
            .running
            .insert(id, Assignment::Queued(job.clone()));

        let (host, status) = (self.clone(), status.clone());
        spawn_local(async move {
            let parts = job.parts.guard().take();
            drop(job);
            let Some(Parts { run, lost }) = parts else {
                host.done(id);
                return;
            };

            let queued = host
                .state
                .guard()
                .running
                .insert(id, Assignment::Running(lost));
            drop(queued);

            let finish = run().await;

            let worker = host.clone();
            finish(Box::new(move |result| match result {
                WorkerStatus::Reusable => {}
                WorkerStatus::Failed if status.get() == WorkerStatus::Broken => {}
                WorkerStatus::Failed => status.set(result),
                WorkerStatus::Broken => {
                    status.set(result);
                    worker.state.guard().retiring = true;
                }
            }));

            host.done(id);
        });
    }

    fn done(&self, id: u32) {
        let done = self.state.guard().running.remove(&id);
        drop(done);
        self.wake();
    }

    fn lost(&self, lost: Lost) {
        let (next, running) = {
            let mut state = self.state.guard();
            state.closed = true;
            (
                core::mem::take(&mut state.next),
                core::mem::take(&mut state.running),
            )
        };

        let mut pending = Vec::new();
        for assignment in running.into_values() {
            match assignment {
                Assignment::Queued(job) => pending.push(job),
                Assignment::Running(on_lost) => contain(|| on_lost(lost.clone(), None)),
            }
        }

        for job in pending.into_iter().chain(next) {
            contain(|| match (&lost, job.place) {
                (Lost::Trapped(_), Place::Shared(workers)) => enqueue(job, workers),
                (Lost::Trapped(_), Place::Own) | (Lost::Unstarted | Lost::NoWorker(_), _) => {
                    job.lose(lost.clone());
                }
            });
        }
    }
}
impl HostState {
    fn load(&self) -> usize {
        self.next.len() + self.running.len()
    }
}

fn contain(cleanup: impl FnOnce()) {
    if let Err(panics) = caught(cleanup) {
        let what = crate::AktorWhat::Task;
        let report = (Verdict::panicked(&panics), lines(&panics));
        report_to_open_app(String::new(), what, None, report);
    }
}
