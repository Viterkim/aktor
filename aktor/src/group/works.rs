use super::*;
use super::{impls::is_stopping, shutdown::wait_until};
use crate::AktorAtStop;
#[cfg(aktor_browser_threads)]
use crate::threads::{Host, Job, SharedWorker};
#[cfg(aktor_threads)]
use crate::work::Pool;
use crate::work::Work;
use alloc::vec::Vec;
use er::*;

impl AktorKillSwitch {
    #[cfg(aktor_dedicated)]
    pub fn set_task_runtime(&self, runtime: crate::AktorRuntime) {
        self.control.task_runtime.get_or_init(|| runtime);
    }

    #[cfg(aktor_dedicated)]
    pub fn task_runtime(&self) -> crate::AktorRuntime {
        self.app()
            .control
            .task_runtime
            .get()
            .cloned()
            .unwrap_or_default()
    }

    pub fn new_member(mut self) -> Self {
        self.member = Member::new(crate::ActorId::next());
        self
    }

    pub fn attach_work(&self, work: &Arc<Work>) -> bool {
        if self.register_work(work) {
            return true;
        }

        match work.at_stop {
            AktorAtStop::CanBeCut | AktorAtStop::CantStop => false,
            AktorAtStop::MustStart | AktorAtStop::MustFinish => {
                self.closing_app().is_some_and(|app| {
                    work.move_to(&app);
                    app.register_work(work)
                })
            }
        }
    }

    pub fn closing_app(&self) -> Option<Self> {
        let app = {
            let state = self.control.lock();
            state.app().or_else(|| state.refused_by.upgrade())?
        };
        let app_stop = app.stopping.get()?;
        let runner_stop = self.control.stopping.get()?;

        (runner_stop >= app_stop).then(|| Self {
            control: app,
            member: self.member,
        })
    }

    fn register_work(&self, work: &Arc<Work>) -> bool {
        let now = Instant::now();
        let app;
        let closing = {
            let mut state = self.control.lock();
            if state.finished
                || state.work_registration_closed
                || state.deadline.is_some_and(|at| now >= at)
            {
                return false;
            }

            app = state.app();
            let closing = state.stopping() || is_stopping(&app);
            state.works.insert(work.id, work.clone());
            closing
        };

        if closing {
            work.request_stop();
        }
        true
    }

    pub fn remove_work(&self, id: crate::ActorId) {
        let removed = self.control.lock().works.remove(&id);
        drop(removed);
        self.unregister_finished_runner();
    }

    pub(crate) fn work_failed(&self, failure: crate::AktorFailureInput) -> crate::Delivery {
        self.record(failure, false, true, None, |_| {})
    }

    pub fn is_closing(&self) -> bool {
        let app = self.control.lock().app();
        self.is_stopping() || is_stopping(&app)
    }

    pub fn request_work_stop(&self) {
        let works: Vec<_> = self.control.lock().works.values().cloned().collect();

        for work in works {
            work.request_stop();
        }
        #[cfg(aktor_browser_threads)]
        if self.is_stopping() {
            self.dismiss_idle();
        }
    }

    pub fn close_work_registration(&self) {
        self.control.lock().work_registration_closed = true;
    }

    pub async fn wait_for_start(&self) {
        #[cfg(aktor_dedicated)]
        if !self.control.lock().listening {
            return;
        }

        let mut start = watch::Receiver::<StartPoll, Signals>::of(self.control.signals.clone());
        let _ = start.wait_for(|poll| *poll == StartPoll::Gone).await;
    }

    pub fn start_running(&self) -> bool {
        *self.control.signals.start_poll.borrow() == StartPoll::Running
    }

    pub fn report_stuck_start(&self) {
        self.fail(AktorFailureInput::from_tree(er_new!(
            crate::AktorFailureSource::GroupDriver,
            "`start` was still running at the shutdown deadline"
        )));
    }

    fn active_work(&self) -> Vec<Arc<Work>> {
        self.control
            .lock()
            .works
            .values()
            .filter(|work| !work.is_finished())
            .cloned()
            .collect()
    }

    pub async fn wait_for_other_work(&self, own: &Work) {
        let wait = async {
            loop {
                let mut others = self.active_work();
                others.retain(|work| work.id != own.id && !work.cant_wait());
                if others.is_empty() {
                    return;
                }

                let stopped = others.iter().map(|work| work.finished.stopped());
                futures_util::future::join_all(stopped).await;
            }
        };
        wait_until(self.deadline(), wait).await;
    }

    pub async fn wait_for_work(&self) {
        loop {
            let works = self.active_work();
            if works.is_empty() {
                return;
            }

            let stopped = works.into_iter().map(|work| async move {
                work.wait_for_start().await;
                if work.cant_wait() {
                    work.end_early(true).await;
                }
                work.finished.stopped().await;
            });
            futures_util::future::join_all(stopped).await;
        }
    }

    pub async fn cut_work(&self) {
        self.close_work_registration();
        #[cfg(aktor_dedicated)]
        self.close_workers();
        let works = self.active_work();

        #[cfg(not(target_family = "wasm"))]
        if self.control.process() == crate::AktorProcess::Exit
            && works.iter().any(|work| !work.cant_wait())
        {
            self.control.lock().aborting = true;
        }

        // Mark all timeouts before running any `end` callback because one callback can unblock the other threads.
        let cleanup: Vec<_> = works.iter().map(|work| work.end_early(false)).collect();
        for work in &works {
            work.cut();
        }
        for end in cleanup {
            end.await;
        }
    }
}

#[cfg(aktor_threads)]
impl State {
    fn workers_closed(&self) -> bool {
        #[cfg(aktor_dedicated)]
        return self.workers.closed;
        #[cfg(aktor_browser_threads)]
        self.finished
    }

    fn waiting_task(&self, pool: Pool) -> Option<Arc<Work>> {
        #[cfg(aktor_dedicated)]
        return self.workers.waiting_task(pool);
        #[cfg(aktor_browser_threads)]
        self.hosts
            .iter()
            .filter(|host| host.pool == pool)
            .filter_map(|host| host.waiting_task())
            .min_by_key(|work| work.id)
    }
}

#[cfg(aktor_threads)]
impl AktorKillSwitch {
    pub(crate) fn watch_tasks(&self) {
        let mut state = self.control.lock();
        if state.watching_tasks || state.workers_closed() {
            return;
        }
        state.watching_tasks = true;
        drop(state);

        // A worker stuck inside a poll can't notice that the queue stopped moving.
        let app = self.downgrade();
        #[cfg(aktor_dedicated)]
        if let Err(error) = start_reaper(move || {
            crate::executor::aktor_block_on(app.watch_tasks());
        }) {
            self.fail(AktorFailureInput::from_tree(er_new!(
                crate::AktorFailureSource::GroupDriver,
                error
            )));
        }
        #[cfg(aktor_browser_threads)]
        wasm_bindgen_futures::spawn_local(app.watch_tasks());
    }
}

#[cfg(aktor_threads)]
impl WeakKill {
    async fn watch_tasks(self) {
        let mut heads = [None; Pool::MANAGED.len()];

        loop {
            let Some(app) = self.upgrade() else {
                return;
            };
            let waiting = {
                let mut state = app.control.lock();
                let waiting = Pool::MANAGED.map(|pool| state.waiting_task(pool));
                if state.workers_closed() || waiting.iter().all(Option::is_none) {
                    state.watching_tasks = false;
                    return;
                }

                waiting
            };

            let now = Instant::now();
            for (head, work) in heads.iter_mut().zip(waiting) {
                let Some(work) = work else {
                    *head = None;
                    continue;
                };
                #[cfg(aktor_browser_threads)]
                if app.waiting_for_host(work.pool(), now) {
                    continue;
                }
                let (since, warned) = match head {
                    Some((id, since, warned)) if *id == work.id => (since, warned),
                    _ => {
                        *head = Some((work.id, now, false));
                        continue;
                    }
                };

                app.help_queue(&work);
                if !*warned && now.saturating_duration_since(*since) >= Duration::from_secs(1) {
                    *warned = true;
                    let message = format!(
                        "Aktor task '{}' has been first in line for a second. All its workers are busy.",
                        work.name
                    );
                    #[cfg(aktor_dedicated)]
                    crate::report::LateFailure::text(move || message).queue();
                    #[cfg(aktor_browser_threads)]
                    crate::report::print_late("Aktor task waiting", &message);
                }
            }
            drop(app);
            crate::aktor_delay(crate::work::WATCH_INTERVAL).await;
        }
    }
}

#[cfg(aktor_browser_threads)]
impl AktorKillSwitch {
    pub(crate) fn keep_idle(&self, worker: SharedWorker) -> bool {
        let mut state = self.control.lock();
        if state.stopping() || state.finished {
            return false;
        }

        state.idle.push(worker);
        true
    }

    pub(crate) fn take_idle(&self) -> Option<SharedWorker> {
        self.control.lock().idle.pop()
    }

    pub(crate) fn find_host(
        &self,
        pool: Pool,
        workers: usize,
        open: impl FnOnce() -> Option<Arc<Host>>,
    ) -> Option<Arc<Host>> {
        let mut state = self.control.lock();
        state.hosts.retain(|host| !host.is_closed());

        let hosts = state.hosts.iter().filter(|host| host.pool == pool);
        let limit = pool.most(workers);
        let full = hosts.clone().count() >= limit;
        let available = hosts.clone().filter(|host| host.accepts_jobs());
        let retry = pool != Pool::Shared && state.retry_worker[pool as usize].is_some();
        let share = full || retry || available.clone().count() >= workers;
        let host = match available.take(limit).min_by_key(|host| host.load()) {
            Some(host) if share || host.load() == 0 => Some(host),
            None if full && pool == Pool::Shared => hosts.max_by_key(|host| host.load()),
            None if full => return None,
            Some(_) | None => None,
        };
        if let Some(host) = host {
            return Some(host.clone());
        }

        let host = open()?;
        state.hosts.push(host.clone());
        Some(host)
    }

    pub(crate) fn pool_unavailable(
        &self,
        pool: Pool,
        workers: usize,
    ) -> Option<crate::work::Unavailable> {
        let state = self.control.lock();
        let hosts = state.hosts.iter().filter(|host| host.pool == pool);
        if hosts.clone().count() < pool.most(workers) {
            return None;
        }
        crate::work::Unavailable::all(hosts.map(|host| host.unavailable_since()))
    }

    pub(crate) fn fallback_host(&self, pool: Pool) -> Option<Arc<Host>> {
        let mut state = self.control.lock();
        let hosts = state
            .hosts
            .iter()
            .filter(|host| host.pool == pool && host.accepts_jobs());
        let opening = hosts.clone().any(|host| !host.is_ready());
        let host = hosts
            .min_by_key(|host| (!host.is_ready(), host.load()))?
            .clone();

        if !opening {
            state.retry_worker[pool as usize] = Some(Instant::now() + Duration::from_secs(1));
        }
        Some(host)
    }

    fn waiting_for_host(&self, pool: Pool, now: Instant) -> bool {
        let mut state = self.control.lock();
        let mut hosts = state
            .hosts
            .iter()
            .filter(|host| host.pool == pool && !host.is_closed());
        let mut loading = hosts.clone().filter(|host| !host.is_ready());
        let Some(latest) = loading.next_back() else {
            return false;
        };
        if now.saturating_duration_since(latest.opening_since) < Duration::from_secs(1)
            || !hosts.any(|host| host.is_ready())
        {
            return true;
        }

        // Give the workers that already loaded a turn before starting another download.
        if state.retry_worker[pool as usize].is_none() {
            state.retry_worker[pool as usize] = Some(now + Duration::from_secs(1));
            drop(state);
            self.wake_tasks(pool);
            return true;
        }
        false
    }

    fn help_queue(&self, work: &Work) {
        let pool = work.pool();
        let mut state = self.control.lock();
        state.hosts.retain(|host| !host.is_closed());
        let hosts = state.hosts.iter().filter(|host| host.pool == pool);
        let room = pool
            .most(Host::limit())
            .saturating_sub(hosts.clone().count());
        if room == 0 || state.retry_worker[pool as usize].is_some_and(|at| Instant::now() < at) {
            drop(state);
            self.wake_tasks(pool);
            return;
        }

        let mut queued = 0;
        let mut parked = false;
        for host in hosts {
            queued += host.queued();
            parked |= host.accepts_jobs() && host.parked();
        }

        let count = queued.min(if parked { room } else { 1 });
        let extra: Vec<_> = (0..count)
            .map(|_| Host::new(pool, self.downgrade()))
            .collect();
        state.retry_worker[pool as usize] = None;
        state.hosts.extend(extra.iter().cloned());
        drop(state);

        for host in extra {
            host.open();
        }
    }

    pub(crate) fn next_task(&self, worker: &Host) -> Option<Arc<Job>> {
        let pool = worker.pool;
        let mut state = self.control.lock();
        if worker.has_waiters()
            && state.retry_worker[pool as usize].is_none()
            && state
                .hosts
                .iter()
                .filter(|host| host.pool == pool && host.is_ready() && !host.is_closed())
                .count()
                < pool.most(Host::limit())
        {
            return None;
        }

        loop {
            let Some((_, host)) = state
                .hosts
                .iter()
                .filter(|host| host.pool == pool)
                .filter_map(|host| Some((host.first_task()?, host)))
                .min_by_key(|(id, _)| *id)
            else {
                state.retry_worker[pool as usize] = None;
                return None;
            };

            if let Some(job) = host.take_task() {
                return Some(job);
            }
        }
    }

    pub(crate) fn remove_queued_job(&self, job: &Job) {
        let host = self
            .control
            .lock()
            .hosts
            .iter()
            .find(|host| host.remove_job(job))
            .cloned();

        if let Some(host) = host {
            host.wake();
        }
    }

    pub fn abandon_host(&self, work: crate::ActorId) {
        let host = self
            .control
            .lock()
            .hosts
            .iter()
            .find(|host| host.runs(work))
            .cloned();

        if let Some(host) = host {
            host.abandon();
        }
    }

    pub(crate) fn wake_tasks(&self, pool: Pool) {
        let state = self.control.lock();
        for host in state.hosts.iter().filter(|host| host.pool == pool) {
            host.wake();
        }
    }

    pub fn forget_idle(&self, id: u32) {
        self.remove_idle(id, 0);
    }

    pub fn release_idle(&self, id: u32) -> bool {
        const KEEP: usize = 4;
        self.remove_idle(id, KEEP)
    }

    fn remove_idle(&self, id: u32, keep: usize) -> bool {
        let mut state = self.control.lock();
        if state.idle.len() <= keep {
            return false;
        }
        let Some(index) = state.idle.iter().position(|worker| worker.id == id) else {
            return false;
        };

        let removed = state.idle.remove(index);
        drop(state);
        drop(removed);
        true
    }

    pub fn dismiss_idle(&self) {
        let (idle, hosts) = {
            let mut state = self.control.lock();
            (core::mem::take(&mut state.idle), state.hosts.clone())
        };

        for worker in idle {
            worker.dismiss();
        }
        for host in hosts {
            host.wake();
        }
    }
}
