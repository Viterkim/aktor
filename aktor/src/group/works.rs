use super::*;
use super::{impls::is_stopping, shutdown::wait_until};
use crate::AktorAtStop;
#[cfg(aktor_browser_threads)]
use crate::threads::{Host, SharedWorker};
use crate::work::Work;
use alloc::vec::Vec;
use er::*;

impl AktorKillSwitch {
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

        let failed = self.failed_start().is_some();
        let mut start = watch::Receiver::<StartPoll, Signals>::of(self.control.signals.clone());
        loop {
            let poll = *start.borrow_and_update();
            let busy = match poll {
                StartPoll::Running => true,
                StartPoll::Between => failed && !self.control.start_blocked.load(Ordering::Acquire),
                StartPoll::Gone => false,
            };
            if !busy || start.changed().await.is_err() {
                return;
            }
        }
    }

    pub fn start_running(&self) -> bool {
        match *self.control.signals.start_poll.borrow() {
            StartPoll::Running => true,
            StartPoll::Between | StartPoll::Gone => false,
        }
    }

    pub fn report_stuck_start(&self) {
        self.fail(AktorFailureInput::from_tree(er_new!(
            crate::AktorFailureSource::GroupDriver,
            "its `start` was still running when the grace was over"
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
        let works = self.active_work();

        #[cfg(not(target_family = "wasm"))]
        if self.control.process() == crate::AktorProcess::Exit
            && works.iter().any(|work| !work.cant_wait())
        {
            self.control.lock().aborting = true;
        }

        // Mark all timeouts before running any `end`, one callback can unblock the other threads.
        let cleanup: Vec<_> = works.iter().map(|work| work.end_early(false)).collect();
        for work in &works {
            work.cut();
        }
        for end in cleanup {
            end.await;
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
        workers: usize,
        open: impl FnOnce() -> Option<Arc<Host>>,
    ) -> Option<Arc<Host>> {
        let mut state = self.control.lock();
        state.hosts.retain(|host| !host.is_closed());

        let full = state.hosts.len() >= workers;
        let available = state.hosts.iter().filter(|host| host.accepts_jobs());
        let host = match available.take(workers).min_by_key(|host| host.load()) {
            Some(host) if full || host.load() == 0 => Some(host),
            None if full => state.hosts.iter().max_by_key(|host| host.load()),
            Some(_) | None => None,
        };
        if let Some(host) = host {
            return Some(host.clone());
        }

        let host = open()?;
        state.hosts.push(host.clone());
        Some(host)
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
