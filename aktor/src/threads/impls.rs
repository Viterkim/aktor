use super::*;
use crate::{
    AktorInstant,
    panic::{caught, lines},
    report::{Panicked, Verdict, report_to_open_app},
};
use core::{pin::pin, time::Duration};
use er::*;
use futures_util::future::select;
use std::panic::AssertUnwindSafe;
use wasm_bindgen_futures::spawn_local;

const IDLE: Duration = Duration::from_secs(30);

pub fn worker(id: u32) -> Option<SharedWorker> {
    WORKERS.guard().get(&id).cloned()
}

pub fn next_id() -> u32 {
    NEXT.fetch_add(1, Ordering::Relaxed)
}

pub fn launch(job: Arc<Job>) {
    PendingJob::new(job).launch();
}

pub fn on_page() -> bool {
    runtime::thread() == 0
}

pub fn any_crashed() -> bool {
    WITH_JS[1].load(Ordering::Relaxed) != 0
}

pub fn catch_trap(action: impl FnOnce()) -> Result<(), Vec<Panicked>> {
    let mut action = AssertUnwindSafe(Some(action));
    let run = &mut move || {
        if let Some(action) = action.take() {
            action();
        }
    };

    let trapped = runtime::catch_trap(run, wasm_bindgen::exports(), wasm_bindgen::memory());

    match trapped {
        Some(trapped) => {
            WITH_JS[1].fetch_add(1, Ordering::Relaxed);
            let error = JsData::from(JsValue::from(trapped));
            let panic = match error.panic {
                Some(panic) => panic,
                None => Panicked {
                    text: error.to_string(),
                    at: None,
                },
            };
            Err(vec![panic])
        }
        None => Ok(()),
    }
}

#[cfg(panic = "unwind")]
pub fn catch_thrown(run: &mut dyn FnMut()) -> Option<Panicked> {
    let mut run = AssertUnwindSafe(run);
    let thrown = runtime::catch_thrown(&mut move || {
        let run = &mut run;
        (run.0)();
    })?;

    let thrown = JsData::from(JsValue::from(thrown));
    Some(match thrown.panic {
        Some(panic) => panic,
        None => Panicked {
            text: format!("JS threw {thrown}"),
            at: None,
        },
    })
}

pub fn trap_in(tree: &ErTree<crate::AktorFailureSource<()>>) -> Option<&JsData> {
    use crate::{
        group::OpeningThreadCrashed, owner::BrowserThreadErr, setup::work::ThreadErr,
        work::ThreadTrapped,
    };

    if let Some(ThreadErr::Trapped(error)) = tree.er_find() {
        return Some(error);
    }
    if let Some(BrowserThreadErr::Trapped(error)) = tree.er_find() {
        return Some(error);
    }
    if let Some(ThreadTrapped { error }) = tree.er_find() {
        return Some(error);
    }
    tree.er_find()
        .map(|crashed: &OpeningThreadCrashed| &crashed.error)
}

impl From<&JsData> for Verdict {
    fn from(trapped: &JsData) -> Self {
        match &trapped.panic {
            Some(panic) => panic.into(),
            None => crate::AktorHow::Crashed.into(),
        }
    }
}

pub fn track_local_work(work: &Arc<Work>) {
    let thread = runtime::thread();
    if thread == 0 {
        return;
    }

    remove_finished_work(thread);
    LOCAL.guard().push((thread, work.clone()));
}

fn remove_finished_work(thread: u32) {
    let finished: Vec<_> = LOCAL
        .guard()
        .extract_if(.., |(id, work)| *id == thread && work.is_settled())
        .collect();
    drop(finished);
}

pub fn track_start(work: &Arc<Work>) {
    let thread = runtime::thread();
    if thread == 0 {
        return;
    }

    let starter = Work::current().or_else(Work::current_callback);
    let starter = starter.map(|starter| Arc::downgrade(&starter));
    let mut started = STARTED.guard();
    started.retain(|started| started.work.strong_count() != 0);
    started.push(WorkStart {
        thread,
        starter,
        work: Arc::downgrade(work),
    });
}

pub fn track_group(group: WeakKill) -> Option<GroupRegistration> {
    let thread = runtime::thread();
    if thread == 0 {
        return None;
    }

    let id = next_id();
    TRACKED_GROUPS.guard().insert(id, (thread, group));
    Some(GroupRegistration(id))
}
impl Drop for GroupRegistration {
    fn drop(&mut self) {
        TRACKED_GROUPS.guard().remove(&self.0);
    }
}

impl PendingJob {
    pub fn new(job: Arc<Job>) -> Self {
        Self::register(job, false)
    }

    pub fn requeue(job: Arc<Job>) {
        let pending = Self::register(job, true);
        runtime::request_job(pending.0);
    }

    fn register(job: Arc<Job>, requeue: bool) -> Self {
        let id = next_id();
        let request = Request {
            thread: runtime::thread(),
            job,
            requeue,
        };
        PENDING_JOBS.guard().insert(id, request);
        Self(id)
    }

    pub fn refuse(self) {
        let pending = PENDING_JOBS.guard().remove(&self.0);
        if let Some(request) = pending {
            request.job.lose(Lost::Unstarted);
        }
    }

    pub fn launch(self) {
        let Self(id) = self;
        let job = PENDING_JOBS
            .guard()
            .get(&id)
            .map(|request| request.job.clone());
        let Some(job) = job else {
            return;
        };

        match job.place {
            Place::Own if reuse_worker(&job) => {
                PENDING_JOBS.guard().remove(&id);
                return;
            }
            Place::Own => {}
            Place::Shared(_) | Place::Task => hosts::try_enqueue(&job),
        }

        if on_page() {
            PENDING_JOBS.guard().remove(&id);
            assign(job);
        } else {
            runtime::request_job(id);
        }
    }
}

fn assign(job: Arc<Job>) {
    match job.place {
        Place::Own => open(job),
        Place::Shared(_) | Place::Task => {
            if !job.assigned.load(Ordering::Acquire) {
                hosts::enqueue(job.clone());
            } else if matches!(job.place, Place::Task)
                && let Some(app) = job.app.as_ref().and_then(WeakKill::upgrade)
            {
                app.watch_tasks();
            }
            cancel_on_stop(job);
        }
    }
}

fn reuse_worker(job: &Arc<Job>) -> bool {
    let Some(app) = job.app.as_ref().and_then(WeakKill::upgrade) else {
        return false;
    };

    while let Some(worker) = app.take_idle() {
        if worker.try_assign(job) {
            return true;
        }
    }
    false
}

// The caller may hold a lock that `end` needs.
pub fn reject_later(job: Arc<Job>) {
    spawn_local(async move { job.lose(Lost::Unstarted) });
}

pub fn open(job: Arc<Job>) {
    crate::panic::listen();
    let stopped = job.work.as_ref().is_some_and(|work| work.is_cut());
    let closed = job.app.as_ref().is_some_and(|app| app.upgrade().is_none());
    if stopped || closed {
        reject_later(job);
        return;
    }
    if reuse_worker(&job) {
        return;
    }

    let id = next_id();
    let worker = Worker {
        id,
        app: job.app.clone(),
        sleeper: Sleeper::default(),
        state: lock::new(WorkerState {
            next: Some(job.clone()),
            ..WorkerState::default()
        }),
    };
    WORKERS.guard().insert(id, Arc::new(worker));

    let opened = PAGE.with(|(on_job, on_crash)| {
        runtime::open(
            id,
            &job.name,
            &browser_program(),
            wasm_bindgen::module(),
            wasm_bindgen::memory(),
            WITH_JS.as_ptr() as u32,
            cfg!(panic = "unwind"),
            BUILD,
            on_job,
            on_crash,
        )
    });
    if let Err(error) = opened {
        spawn_local(async move { worker_crashed(id, error, false) });
        return;
    }

    cancel_on_stop(job);
}

pub fn cancel_on_stop(job: Arc<Job>) {
    if let Some(work) = job.work.clone() {
        spawn_local(async move {
            select(pin!(work.until_cut()), pin!(work.finished.stopped())).await;
            job.lose(Lost::Unstarted);
        });
    }
}

pub fn page() -> (OnJob, OnCrash) {
    let on_job = |id: u32| {
        let pending = PENDING_JOBS.guard().remove(&id);
        if let Some(request) = pending {
            if request.requeue {
                hosts::enqueue(request.job);
            } else {
                assign(request.job);
            }
        }
    };

    (Closure::new(on_job), Closure::new(worker_crashed))
}

fn worker_crashed(id: u32, error: JsValue, ready: bool) {
    let mut cleanup_panics = Vec::new();
    if let Err(panics) = caught(|| clean_up(id, &error, ready, &mut cleanup_panics)) {
        cleanup_panics.extend(panics);
    }
    if cleanup_panics.is_empty() {
        return;
    }

    cleanup_panics.dedup();
    let error = JsData::from(error);
    let verdict = Verdict::from(&error);
    let report = format!(
        "cleanup on the page panicked after a browser thread crashed\n{error}\n{}",
        lines(&cleanup_panics)
    );
    let what = crate::AktorWhat::Thread;
    report_to_open_app(String::new(), what, None, (verdict, report));
}

fn clean_up(id: u32, error: &JsValue, ready: bool, cleanup_panics: &mut Vec<Panicked>) {
    // Collect `WhenDropped` jobs first. Reporting the crash can mark their starter as finished.
    let mut active_starts: Vec<_> = STARTED
        .guard()
        .extract_if(.., |started| started.thread == id)
        .collect();
    active_starts.retain(|start| !start.starter_finished());

    let mut local: Vec<_> = LOCAL
        .guard()
        .extract_if(.., |(thread, _)| *thread == id)
        .map(|(_, work)| work)
        .collect();
    local.retain(|work| !work.is_settled());
    let crash = Arc::new(Crash::new(id, error, &local));
    for work in local {
        step(cleanup_panics, || work.trapped(crash.report(&work)));
    }

    for work in active_starts
        .iter()
        .filter_map(|start| start.work.upgrade())
    {
        step(cleanup_panics, || work.starter_crashed(&crash.error));
    }

    let pending: Vec<_> = PENDING_JOBS
        .guard()
        .extract_if(.., |_, request| request.thread == id)
        .collect();
    for (_, request) in pending {
        step(cleanup_panics, || {
            let job = request.job;
            if request.requeue {
                return hosts::enqueue(job);
            }
            if job.assigned.load(Ordering::Acquire) {
                return cancel_on_stop(job);
            }
            if job.app.is_none() {
                return open(job);
            }
            if let Some(work) = &job.work {
                work.starter_crashed(&crash.error);
            }
            job.lose(Lost::Unstarted);
        });
    }

    let groups: Vec<_> = TRACKED_GROUPS
        .guard()
        .extract_if(.., |_, (thread, _)| *thread == id)
        .collect();
    for (_, (_, group)) in groups {
        step(cleanup_panics, || group.take_over(crash.error.clone()));
    }
    if ready {
        runtime::sweep_tickets(next_id());
    }

    let worker = WORKERS.guard().remove(&id);
    let Some(worker) = worker else {
        crash.finish();
        return;
    };
    let (on_lost, next) = {
        let mut state = worker.state.guard();
        state.idle = false;
        (state.on_lost.take(), state.next.take())
    };
    if let Some(app) = worker.app() {
        step(cleanup_panics, || app.forget_idle(id));
    }

    let idle = crash.idle;
    if let Some(on_lost) = on_lost {
        step(cleanup_panics, || {
            on_lost(Lost::Trapped(crash.clone()), None)
        });
    }
    step(cleanup_panics, || crash.finish());

    match next {
        Some(job) if ready => {
            launch(job);
            if idle {
                report_idle_crash(&worker, &crash.error);
            }
        }
        Some(job) => step(cleanup_panics, || {
            job.lose(Lost::NoWorker(error.clone().into()))
        }),
        None if idle => report_idle_crash(&worker, &crash.error),
        None => {}
    }
}

fn step(cleanup_panics: &mut Vec<Panicked>, cleanup: impl FnOnce()) {
    if let Err(panics) = caught(cleanup) {
        cleanup_panics.extend(panics);
    }
}

#[derive(Er)]
struct IdleWorkerCrashed {
    error: JsData,
}
fn report_idle_crash(worker: &Worker, error: &JsData) {
    let verdict = Verdict::from(error);
    let report = er_new!(IdleWorkerCrashed {
        error: error.clone()
    })
    .er_report();
    let name = format!("browser worker {}", worker.id);
    let what = crate::AktorWhat::Thread;
    if let Some(app) = worker.app() {
        app.report_failure((crate::AktorFailure::new(name, what, None, verdict), report));
    } else {
        report_to_open_app(name, what, None, (verdict, report));
    }
}

impl WorkStart {
    fn starter_finished(&self) -> bool {
        let starter = self.starter.as_ref();
        starter.is_some_and(|starter| {
            starter
                .upgrade()
                .is_none_or(|starter| starter.is_finished())
        })
    }
}

impl Job {
    pub fn lose(&self, lost: Lost) {
        let parts = self.parts.guard().take();
        if let Some(parts) = parts {
            if self.assigned.load(Ordering::Acquire)
                && let Some(app) = self.app.as_ref().and_then(WeakKill::upgrade)
            {
                app.remove_queued_job(self);
            }

            (parts.lost)(lost, Some(parts.run));
        }
    }
}

impl Worker {
    fn app(&self) -> Option<crate::AktorKillSwitch> {
        self.app.as_ref()?.upgrade()
    }

    fn try_assign(&self, job: &Arc<Job>) -> bool {
        {
            let mut state = self.state.guard();
            if !state.idle {
                return false;
            }

            state.idle = false;
            state.next = Some(job.clone());
        }

        self.sleeper.notify();
        true
    }

    pub fn dismiss(&self) {
        {
            let mut state = self.state.guard();
            state.idle = false;
            state.closing = true;
        }

        self.sleeper.notify();
    }

    pub async fn run(self: Arc<Self>) {
        let next = self.state.guard().next.take();
        let parts = next.as_ref().and_then(|job| job.parts.guard().take());
        let Some(Parts { run, lost }) = parts else {
            self.mark_idle();
            return;
        };

        {
            let mut state = self.state.guard();
            state.on_lost = Some(lost);
            state.active = next
                .as_ref()
                .and_then(|job| job.work.clone())
                .map(Active::Task);
        }
        drop(next);
        let finish = run().await;

        let worker = self.clone();
        finish(Box::new(move |status| match status {
            WorkerStatus::Reusable => worker.mark_idle(),
            WorkerStatus::Failed | WorkerStatus::Broken => worker.dismiss(),
        }));

        let mut state = self.state.guard();
        let done = (state.on_lost.take(), state.active.take());
        drop(state);
        drop(done);
    }

    pub fn mark_idle(self: Arc<Self>) {
        {
            let mut state = self.state.guard();
            if state.closing {
                return;
            }
            state.idle = true;
        }

        let kept = self.app().is_some_and(|app| app.keep_idle(self.clone()));
        if !kept {
            self.dismiss();
        }
    }

    pub fn withdraw(&self) {
        let next = {
            let mut state = self.state.guard();
            state.idle = false;
            state.next.take()
        };

        if let Some(app) = self.app() {
            app.forget_idle(self.id);
        }
        if let Some(job) = next {
            launch(job);
        }
    }

    pub fn wait_for_job(&self) -> bool {
        STARTED.guard().retain(|started| started.thread != self.id);
        remove_finished_work(self.id);
        let mut deadline = AktorInstant::now().checked_add(IDLE);

        loop {
            let armed = self.sleeper.arm();
            {
                let state = self.state.guard();
                if state.next.is_some() {
                    return true;
                }
                if state.closing {
                    break;
                }
            }

            if deadline.is_some_and(|at| at <= AktorInstant::now()) {
                deadline = None;
                if self.app().is_none_or(|app| app.release_idle(self.id)) {
                    break;
                }
            }
            armed.wait(deadline);
        }

        WORKERS.guard().remove(&self.id);
        false
    }
}
