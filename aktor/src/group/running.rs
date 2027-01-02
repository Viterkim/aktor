use super::{AktorKillSwitch, Control, Instant, StartPoll};
use crate::{AktorAt, AktorRunning, AktorWhat, lock::lock};

impl Control {
    pub fn check_stops(&self) {
        #[cfg(aktor_dedicated)]
        if let Some(watchers) = self.slow.get() {
            for watcher in lock(watchers).iter() {
                watcher.ring();
            }
        }
    }
}

impl AktorKillSwitch {
    // Hold the lock that protects the timestamp or the watcher can wake up and miss the stop.
    pub fn stop_time(&self) -> Instant {
        self.control.check_stops();
        Instant::now()
    }

    #[cfg(any(aktor_threads, aktor_task, aktor_browser_local))]
    pub fn mark_actor_stopping(&self) {
        if let Some(actor) = self.control.lock().report.actor_mut(self.actor_id()) {
            actor.stopping.get_or_insert_with(Instant::now);
        }

        self.control.check_stops();
    }

    pub(crate) fn running_now(&self) -> Vec<AktorRunning> {
        let starting = *self.control.signals.start_poll.borrow() == StartPoll::Running;
        let in_callback = self
            .control
            .failures
            .get()
            .is_some_and(|failures| failures.in_callback());
        let entries = self
            .control
            .actors
            .upgrade()
            .map(|actors| lock(&actors).clone());

        let state = self.control.lock();
        if self.control.has_joined() {
            return Vec::new();
        }

        let starting = starting && !state.joins_owner();
        let report = &state.report;
        let mut running = report.running(|id| state.ending == Some(id));

        let mut callback = |name: &str, at, stopping| {
            running.push(AktorRunning {
                name: name.into(),
                what: if report.is_runner {
                    AktorWhat::Runner
                } else {
                    AktorWhat::App
                },
                line: report.started_line(),
                at,
                stopping,
                at_stop: None,
            });
        };

        if starting {
            callback(
                "start",
                AktorAt::Start,
                self.control.stopping.get().copied(),
            );
        }
        if in_callback {
            callback("on_failure", AktorAt::Body, None);
        }
        if state.callback_running {
            callback("on_close", AktorAt::End, None);
        }

        let jobs: Vec<_> = entries
            .iter()
            .flatten()
            .filter_map(|entry| {
                let actor = report
                    .actors
                    .iter()
                    .find(|actor| actor.id == entry.id && actor.hangs())?;
                Some((entry, actor.name.clone()))
            })
            .collect();

        #[cfg(aktor_dedicated)]
        running.extend(state.workers.joining().map(|name| AktorRunning {
            name: name.clone(),
            what: AktorWhat::Thread,
            line: None,
            at: AktorAt::Drop,
            stopping: self.control.stopping.get().copied(),
            at_stop: None,
        }));

        let runners: Vec<_> = state.runners.values().cloned().collect();
        #[cfg(aktor_works)]
        let works: Vec<_> = state.works.values().cloned().collect();
        drop(state);

        for (entry, name) in jobs {
            running.extend(entry.owned.jobs(&name));
        }

        #[cfg(aktor_works)]
        running.extend(works.iter().filter_map(|work| work.running()));

        for runner in runners {
            running.extend(runner.running_now());
        }
        running
    }
}
