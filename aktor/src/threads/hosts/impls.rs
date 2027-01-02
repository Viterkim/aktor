use super::*;
use crate::{
    AktorInstant,
    panic::{caught, lines},
    report::{Verdict, report_to_open_app},
    slot::yield_now,
    threads::impls::{next_id, open, reject_later, worker},
    timeout::browser_sleep,
};
use core::{cell::Cell, pin::pin, time::Duration};
use futures_util::future::{Either, select};
use tokio::sync::oneshot;
use wasm_bindgen_futures::spawn_local;

const TURN: Duration = Duration::from_millis(4);
const IDLE: Duration = Duration::from_secs(30);

impl Job {
    fn pool(&self) -> (Pool, usize) {
        match self.place {
            Place::Task => {
                let pool = self.work.as_ref().map_or(Pool::Wait, |work| work.pool());
                (pool, Host::limit())
            }
            Place::Shared(workers) => (Pool::Shared, workers),
            Place::Own => (Pool::Shared, 1),
        }
    }
}

pub fn try_enqueue(job: &Arc<Job>) {
    let (pool, workers) = job.pool();
    let Some(app) = job.app.as_ref().and_then(WeakKill::upgrade) else {
        return;
    };

    while let Some(host) = app.find_host(pool, workers, || None) {
        if !host.is_ready() || host.try_assign(job) {
            return;
        }
    }
}

pub fn enqueue(job: Arc<Job>) {
    let (pool, workers) = job.pool();
    let stopped = job.work.as_ref().is_some_and(|work| work.is_cut());
    let app = job.app.as_ref().filter(|_| !stopped);
    let Some(app) = app.and_then(WeakKill::upgrade) else {
        reject_later(job);
        return;
    };

    loop {
        let mut new = None;
        let host = app.find_host(pool, workers, || {
            let host = Host::new(pool, app.downgrade());
            new = Some(host.clone());
            Some(host)
        });

        let Some(host) = host else {
            let queued = AktorInstant::now();
            spawn_local(async move {
                loop {
                    browser_sleep(crate::work::WATCH_INTERVAL).await;
                    if job.work.as_ref().is_some_and(|work| work.is_cut()) {
                        return job.lose(Lost::Unstarted);
                    }

                    let Some(stall) = app.pool_unavailable(pool, workers) else {
                        return enqueue(job);
                    };
                    if stall.expired(Some(queued)) {
                        let reason = "no healthy task worker left";
                        return job.lose(Lost::NoWorker(JsValue::from_str(reason).into()));
                    }
                }
            });
            return;
        };
        let assigned = host.try_assign(&job);
        if let Some(host) = new {
            host.open();
        }
        if assigned {
            if pool != Pool::Shared {
                app.watch_tasks();
            }
            return;
        }
    }
}

impl Host {
    pub fn new(pool: Pool, app: WeakKill) -> Arc<Self> {
        Arc::new(Self {
            pool,
            opening_since: AktorInstant::now(),
            app,
            sleeper: Sleeper::default(),
            state: lock::new(HostState::default()),
        })
    }

    pub fn limit() -> usize {
        runtime::parallelism().clamp(2, 8)
    }

    pub fn accepts_jobs(&self) -> bool {
        let state = self.state.guard();
        !state.retiring && !state.closed && state.abandoned.is_none()
    }

    pub fn unavailable_since(&self) -> Option<AktorInstant> {
        let state = self.state.guard();
        state.abandoned.filter(|_| !state.closed)
    }

    pub fn runs(&self, id: ActorId) -> bool {
        let state = self.state.guard();
        self.pool != Pool::Shared
            && state.running.values().any(|assignment| match assignment {
                Assignment::Running(work, _) => work.as_ref().is_some_and(|work| work.id == id),
                Assignment::Queued(_) => false,
            })
    }

    pub fn running(&self) -> Vec<Arc<Work>> {
        self.state
            .guard()
            .running
            .values()
            .filter_map(|assignment| match assignment {
                Assignment::Running(work, _) => work.clone(),
                Assignment::Queued(_) => None,
            })
            .collect()
    }

    // `serve` clears this once the worker gets back to its event loop.
    pub fn abandon(&self) {
        let pending = {
            let mut state = self.state.guard();
            state.abandoned.get_or_insert_with(AktorInstant::now);
            core::mem::take(&mut state.next)
        };
        self.wake();

        for job in pending {
            if on_page() {
                enqueue(job);
            } else {
                PendingJob::requeue(job);
            }
        }
    }

    pub fn is_closed(&self) -> bool {
        self.state.guard().closed
    }

    pub fn load(&self) -> usize {
        self.state.guard().load()
    }

    pub fn has_waiters(&self) -> bool {
        !self.state.guard().running.is_empty()
    }

    pub fn queued(&self) -> usize {
        self.state.guard().next.len()
    }

    pub fn parked(&self) -> bool {
        self.state.guard().parked
    }

    pub fn is_ready(&self) -> bool {
        self.state.guard().ready
    }

    pub fn wake(&self) {
        self.sleeper.notify();
    }

    fn try_assign(&self, job: &Arc<Job>) -> bool {
        let wake_others = {
            let mut state = self.state.guard();
            let leaving = state.retiring || state.abandoned.is_some();
            if state.closed || (self.pool != Pool::Shared && leaving) {
                return false;
            }

            job.assigned.store(true, Ordering::Release);
            state.next.push_back(job.clone());
            self.pool != Pool::Shared
                && (!state.ready || !state.running.is_empty())
                && state.next.len() == 1
        };

        if wake_others && let Some(app) = self.app.upgrade() {
            app.wake_tasks(self.pool);
        } else {
            self.wake();
        }
        true
    }

    pub fn open(self: Arc<Self>) {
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

        open(Arc::new(Job {
            name: "aktor tasks".into(),
            app: Some(app),
            work: None,
            place: Place::Own,
            assigned: AtomicBool::new(false),
            parts: lock::new(Some(parts)),
        }));
    }

    async fn serve(self: &Arc<Self>) -> WorkerStatus {
        if let Some(worker) = worker(runtime::thread()) {
            worker.state.guard().active = Some(Active::Host(self.clone()));
        }
        self.state.guard().ready = true;
        let status = Rc::new(Cell::new(WorkerStatus::Reusable));
        let mut turn = None;

        loop {
            let armed = self.sleeper.arm();
            {
                let mut state = self.state.guard();
                if !state.retiring {
                    state.abandoned = None;
                }
            }
            if self.pool != Pool::Shared {
                let start = *turn.get_or_insert_with(AktorInstant::now);
                if self.start_task(&status).await {
                    // spawn_local keeps queuing microtasks ahead of the browser's timers.
                    if AktorInstant::now().saturating_duration_since(start) >= TURN {
                        yield_now().await;
                        turn = None;
                    }
                    continue;
                }
                turn = None;
            } else if let Some(job) = self.take_task() {
                self.start(job, &status);
                continue;
            }

            if self.close_if_idle(false) {
                break;
            }
            if self.load() != 0 {
                self.state.guard().parked = true;
                armed.next().await;
                self.state.guard().parked = false;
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

    // Use the same lock as `try_assign` so no task can queue between the idle check and close.
    fn close_if_idle(&self, idle: bool) -> bool {
        let closing = idle || self.app.upgrade().is_none_or(|app| app.is_stopping());

        let mut state = self.state.guard();
        let close = state.load() == 0 && (closing || state.retiring);
        state.closed |= close;
        close
    }

    pub fn waiting_task(&self) -> Option<Arc<Work>> {
        self.state.guard().next.front()?.work.clone()
    }

    pub fn first_task(&self) -> Option<ActorId> {
        Some(self.state.guard().next.front()?.work.as_ref()?.id)
    }

    pub fn take_task(&self) -> Option<Arc<Job>> {
        let mut state = self.state.guard();
        let job = state.next.pop_front()?;
        crate::room::trim_queue(&mut state.next);
        Some(job)
    }

    pub fn remove_job(&self, job: &Job) -> bool {
        let mut state = self.state.guard();
        let Some(index) = state
            .next
            .iter()
            .position(|queued| core::ptr::eq(&**queued, job))
        else {
            return false;
        };

        state.next.remove(index);
        crate::room::trim_queue(&mut state.next);
        true
    }

    async fn start_task(self: &Arc<Self>, status: &Rc<Cell<WorkerStatus>>) -> bool {
        let (started, next) = oneshot::channel();
        let (host, status) = (self.clone(), status.clone());

        // A previous poll can block this worker before spawn_local gets a turn.
        // Leave the job where another worker can take it until then.
        spawn_local(async move {
            let job = match host.app.upgrade() {
                Some(app) if host.accepts_jobs() => app.next_task(&host),
                _ => host.take_task(),
            };
            let _ = started.send(job.is_some());
            if let Some(job) = job {
                host.run(next_id(), job, status).await;
            }
        });
        next.await.unwrap_or(false)
    }

    fn start(self: &Arc<Self>, job: Arc<Job>, status: &Rc<Cell<WorkerStatus>>) {
        let id = next_id();
        self.state
            .guard()
            .running
            .insert(id, Assignment::Queued(job.clone()));

        let (host, status) = (self.clone(), status.clone());
        spawn_local(async move {
            host.run(id, job, status).await;
        });
    }

    async fn run(self: &Arc<Self>, id: u32, job: Arc<Job>, status: Rc<Cell<WorkerStatus>>) {
        let parts = job.parts.guard().take();
        let work = job.work.clone();
        drop(job);
        let Some(Parts { run, lost }) = parts else {
            self.done(id);
            return;
        };

        let (queued, backlog) = {
            let mut state = self.state.guard();
            let queued = state.running.insert(id, Assignment::Running(work, lost));
            (queued, self.pool != Pool::Shared && !state.next.is_empty())
        };
        drop(queued);
        if backlog && let Some(app) = self.app.upgrade() {
            app.wake_tasks(self.pool);
        }

        let finish = run().await;

        let worker = self.clone();
        finish(Box::new(move |result| match result {
            WorkerStatus::Reusable => {}
            WorkerStatus::Failed if status.get() == WorkerStatus::Broken => {}
            WorkerStatus::Failed => status.set(result),
            WorkerStatus::Broken => {
                status.set(result);
                worker.retire();
            }
        }));

        self.done(id);
    }

    fn retire(&self) {
        let pending = {
            let mut state = self.state.guard();
            state.retiring = true;
            state.abandoned.get_or_insert_with(AktorInstant::now);
            if self.pool == Pool::Shared {
                return;
            }

            core::mem::take(&mut state.next)
        };

        for job in pending {
            PendingJob::requeue(job);
        }
    }

    fn done(&self, id: u32) {
        let done = {
            let mut state = self.state.guard();
            let done = state.running.remove(&id);
            if state.retiring && state.load() == 0 && self.pool != Pool::Shared {
                state.closed = true;
            }
            done
        };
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
                Assignment::Running(_, on_lost) => contain(|| on_lost(lost.clone(), None)),
            }
        }

        let fallback = if self.pool != Pool::Shared && matches!(lost, Lost::NoWorker(_)) {
            self.app
                .upgrade()
                .and_then(|app| app.fallback_host(self.pool))
        } else {
            None
        };
        for job in pending.into_iter().chain(next) {
            contain(|| match (&lost, job.place) {
                (Lost::Trapped(_), Place::Shared(_) | Place::Task) => enqueue(job),
                (Lost::NoWorker(_), Place::Task)
                    if fallback.as_ref().is_some_and(|host| host.try_assign(&job)) => {}
                (Lost::Trapped(_), Place::Own) | (Lost::Unstarted | Lost::NoWorker(_), _) => {
                    job.lose(lost.clone());
                }
            });
        }
        if let Some(host) = fallback {
            host.wake();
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
