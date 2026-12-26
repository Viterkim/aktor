use super::*;
use super::{
    impls::is_stopping,
    shutdown::{bounded, bounded_by},
};
use crate::AktorAtStop;
#[cfg(aktor_browser_threads)]
use crate::threads::{Host, SharedSeat};
use crate::work::{GaveUp, Work};
use alloc::vec::Vec;
use er::*;

impl AktorKillSwitch {
    pub fn new_member(mut self) -> Self {
        self.member = Member::new(crate::ActorId::next());
        self
    }

    pub fn attach_work(&self, work: &Arc<Work>) -> bool {
        if self.takes_work(work) {
            return true;
        }

        // When the app closes a save still starts, and then it moves from its closed runner to the app.
        match work.at_stop {
            AktorAtStop::CanBeCut | AktorAtStop::CantStop => false,
            AktorAtStop::MustFinish => self.closing_app().is_some_and(|app| {
                work.moves_to(&app);
                app.takes_work(work)
            }),
        }
    }

    pub fn closing_app(&self) -> Option<Self> {
        let app = {
            let state = self.control.lock();
            state.app().or_else(|| state.refused_by.upgrade())?
        };
        let closing = app.stopping.get()?;
        let closed = self.control.stopping.get()?;

        (closed >= closing).then(|| Self {
            control: app,
            member: self.member,
        })
    }

    fn takes_work(&self, work: &Arc<Work>) -> bool {
        let app;
        let closing;
        {
            let mut state = self.control.lock();
            if state.finished || state.works_over {
                return false;
            }

            app = state.app();
            closing = state.deadline.is_some() || is_stopping(&app);
            state.works.insert(work.id, work.clone());
        }

        if closing {
            work.starts_late();
        }
        true
    }

    pub fn work_gone(&self, id: crate::ActorId) {
        let gone = self.control.lock().works.remove(&id);
        drop(gone);
        self.one_is_out();
    }

    pub(crate) fn work_failed(&self, failure: crate::AktorFailureInput) {
        self.record(failure, false, true, None, |_| {});
    }

    pub fn is_closing(&self) -> bool {
        let app = self.control.lock().app();
        self.is_stopping() || is_stopping(&app)
    }

    pub fn quit_ended(&self, asked: Option<Instant>) -> bool {
        let quit = self.app().control.stopping.get().copied();
        self.closed_by_quit() && asked.zip(quit).is_some_and(|(asked, quit)| asked >= quit)
    }

    pub fn ask_works(&self) {
        let works: Vec<_> = self.control.lock().works.values().cloned().collect();

        for work in works {
            work.ask();
        }
        #[cfg(aktor_browser_threads)]
        self.dismiss_idle();
    }

    pub fn takes_no_more_works(&self) {
        self.control.lock().works_over = true;
    }

    /// After a failed actor start this also waits for the poll where `start` returns that error. Otherwise nobody may
    /// ever poll it again, so then it only waits for the poll it's in.
    pub async fn wait_for_start(&self, after: Duration) -> bool {
        let failed = self.failed_start().is_some();
        let busy = |now| match now {
            StartPoll::Running => true,
            StartPoll::Between => {
                failed && !self.control.start_never_returns.load(Ordering::Acquire)
            }
            StartPoll::Gone => false,
        };
        let mut start = watch::Receiver::<StartPoll, Signals>::of(self.control.signals.clone());
        if !busy(*start.borrow_and_update()) {
            return false;
        }
        #[cfg(aktor_dedicated)]
        if !self.control.lock().listening {
            return false;
        }

        let grace = self.grace();
        let asked = self.control.stopping.get().copied();
        let last_moment = shutdown_deadline(Instant::now(), crate::report::reserve(grace));
        let until = shutdown_deadline(asked.unwrap_or_else(Instant::now), grace).max(last_moment);
        self.push_deadline(shutdown_deadline(until, after));

        let over = async {
            loop {
                let now = *start.borrow_and_update();
                if !busy(now) || start.changed().await.is_err() {
                    return;
                }
            }
        };
        if bounded(until, over).await.is_some() || grace.is_zero() {
            return false;
        }

        let now = *self.control.signals.start_poll.borrow();
        match now {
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

    fn running(&self) -> impl Iterator<Item = Arc<Work>> + use<> {
        let works: Vec<_> = self.control.lock().works.values().cloned().collect();
        works.into_iter().filter(|work| !work.is_over())
    }

    /// A thread that dropped its own app can't wait for itself.
    pub async fn others_over(&self, own: &Work) {
        let asked = self.control.stopping.get().copied();
        let until = shutdown_deadline(asked.unwrap_or_else(Instant::now), self.grace());

        let over = async {
            loop {
                let others = self.running().filter(|work| work.id != own.id);
                let others: Vec<_> = others.filter(|work| !work.cant_wait()).collect();
                if others.is_empty() {
                    return;
                }

                let over = others.iter().map(|work| work.over.stopped());
                futures_util::future::join_all(over).await;
            }
        };
        bounded(until, over).await;
    }

    pub async fn settle_works(&self, after: Duration) {
        let grace = self.grace();
        let reserve = crate::report::reserve(grace);
        let telling = crate::report::letting_go(grace).max(reserve);
        let mut last = None;

        loop {
            let works: Vec<_> = self.running().collect();
            let Some(until) = works.iter().map(|work| work.out_by()).max() else {
                return;
            };

            // The read can have been stopped long ago, but its `end` only starts now.
            let reads: Vec<_> = works.iter().filter(|work| work.cant_wait()).collect();
            let left = if reads.is_empty() { reserve } else { grace };
            let until = until.max(shutdown_deadline(Instant::now(), left));
            // Works that keep starting new ones can't keep the app from closing.
            let last = *last.get_or_insert_with(|| {
                shutdown_deadline(until, crate::report::end_budget(grace, 1))
            });
            let until = until.min(last);
            self.push_deadline(shutdown_deadline(until, telling.saturating_add(after)));

            // A save can be waiting for the result of a read that never comes back.
            let ends = reads
                .into_iter()
                .map(|work| work.leave(work.give_up(true), until));
            futures_util::future::join_all(ends).await;

            let over = futures_util::future::join_all(works.iter().map(|work| work.over.stopped()));
            let later = || {
                let running = works.iter().filter(|work| !work.is_over());
                let by = running.map(|work| work.out_by()).max();
                let by = by.map_or(until, |by| by.max(until)).min(last);
                self.push_deadline(shutdown_deadline(by, telling.saturating_add(after)));
                by
            };
            bounded_by(until, later, over).await;

            // All at once, one by one they'd use up the time that's left for `on_close`.
            let give_up = shutdown_deadline(Instant::now(), telling);
            let stuck = works.iter().filter(|work| !work.is_over());
            // Give up on all of them before the first `end` runs, that one can hang or let go of the others.
            let stuck: Vec<_> = stuck.map(|work| (work, self.gives_up(work))).collect();
            let left = stuck
                .into_iter()
                .map(|(work, gave_up)| work.leave(gave_up, give_up));
            futures_util::future::join_all(left).await;
            if Instant::now() >= last {
                return;
            }
        }
    }

    fn gives_up(&self, work: &Arc<Work>) -> GaveUp {
        if work.cant_wait() {
            return work.give_up(true);
        }

        #[cfg(not(target_family = "wasm"))]
        match self.control.process() {
            crate::AktorProcess::Exit => self.control.lock().aborting = true,
            crate::AktorProcess::KeepRunning => {}
        }

        work.give_up(false)
    }
}

#[cfg(aktor_browser_threads)]
impl AktorKillSwitch {
    pub(crate) fn keep_idle(&self, seat: SharedSeat) -> bool {
        let mut state = self.control.lock();
        if state.deadline.is_some() || state.finished {
            return false;
        }

        state.idle.push(seat);
        true
    }

    pub(crate) fn take_idle(&self) -> Option<SharedSeat> {
        self.control.lock().idle.pop()
    }

    pub(crate) fn find_host(
        &self,
        workers: usize,
        open: impl FnOnce() -> Option<Arc<Host>>,
    ) -> Option<Arc<Host>> {
        let mut state = self.control.lock();
        state.hosts.retain(|host| !host.is_gone());

        let full = state.hosts.len() >= workers;
        let taking = state.hosts.iter().filter(|host| host.takes());
        let least = taking.take(workers).min_by_key(|host| host.load());
        // All of them are leaving. Take the fullest one, so the others get empty and fresh workers replace them.
        let leaving = || state.hosts.iter().max_by_key(|host| host.load());
        let host = match least {
            Some(host) => Some(host).filter(|host| full || host.load() == 0),
            None => full.then(leaving).flatten(),
        };
        if let Some(host) = host {
            return Some(host.clone());
        }

        let host = open()?;
        state.hosts.push(host.clone());
        Some(host)
    }

    pub fn forget_idle(&self, id: u32) {
        let mut state = self.control.lock();
        let at = state.idle.iter().position(|seat| seat.id == id);
        let removed = at.map(|at| state.idle.remove(at));

        drop(state);
        drop(removed);
    }

    pub fn let_go(&self, id: u32) -> bool {
        const KEEP: usize = 4;

        let mut state = self.control.lock();
        if state.idle.len() <= KEEP {
            return false;
        }
        let Some(at) = state.idle.iter().position(|seat| seat.id == id) else {
            return false;
        };

        let removed = state.idle.remove(at);
        drop(state);
        drop(removed);
        true
    }

    pub fn dismiss_idle(&self) {
        let (idle, hosts) = {
            let mut state = self.control.lock();
            (core::mem::take(&mut state.idle), state.hosts.clone())
        };

        for seat in idle {
            seat.dismiss();
        }
        for host in hosts {
            host.look();
        }
    }
}
