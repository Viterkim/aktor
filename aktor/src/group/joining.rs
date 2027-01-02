use super::{impls::is_stopping, *};
use crate::{lock::lock, start_context::GroupCreation};

impl State {
    pub fn joins_owner(&self) -> bool {
        self.parent.as_ref().is_some_and(|parent| parent.joins)
    }
}

impl GroupCreation {
    /// The actor starts in a group of its own, so a failed or cancelled start can't close the owner.
    pub fn attach_actor(group: &AktorGroup, owner: &AktorKillSwitch) {
        let actor = group.killswitch();
        let app;
        let mut state = owner.control.lock();
        let registration = crate::ActorId::next();

        {
            let mut starting = actor.control.lock();
            starting.report.is_runner = state.report.is_runner;
            starting.parent = Some(Parent {
                group: owner.control.downgrade(),
                registration,
                joins: true,
            });
        }

        app = state.app();
        if state.stopping() || state.finished || is_stopping(&app) {
            drop(state);
            actor.stop_refused();
            return;
        }

        #[cfg(aktor_dedicated)]
        if let Some(wake) = owner.control.slow.get() {
            actor.control.slow.get_or_init(|| wake.clone());
        }
        state.runners.insert(registration, actor);
    }
}

#[cfg(aktor_browser_threads)]
impl AktorGroup {
    /// The owner closes these from its own thread and can't reach JS objects on ours.
    pub fn is_out_of_reach(&self, kind: crate::AktorExecution) -> bool {
        use crate::AktorExecution::{BevyLocal, BrowserLocal, BrowserWebWorker};

        let owner = self.control.lock().app();
        matches!(kind, BevyLocal | BrowserLocal | BrowserWebWorker)
            && owner.is_some_and(|owner| owner.thread != crate::threads::current_thread())
    }
}

impl AktorGroup {
    /// Hand the started actor to its owner. From here the owner closes it and an actor crash closes the owner.
    pub fn join_owner(&mut self) -> bool {
        let own = self.control.own();
        let parent = lock(&own.state)
            .parent
            .as_ref()
            .and_then(|parent| Some((parent.group.upgrade()?, parent.registration)));
        let Some((owner, registration)) = parent else {
            return false;
        };
        let Some(owners) = owner.actors.upgrade() else {
            return false;
        };

        // Lock in this order. `register_owner` locks the actors before the state and `publish` locks
        // the owner before the runner.
        let app;
        let mut entries = lock(&owners);
        let mut started = lock(&self.actors);
        let mut state = owner.lock();
        let mut actor = lock(&own.state);

        // The app can be closing before it reaches this runner.
        app = state.app();
        let closing = state.stopping() || state.finished || is_stopping(&app);
        let failed = actor.report.failed_start_of(self.member.id).is_some();
        if closing || failed || actor.check_registration().is_err() {
            return false;
        }

        // Actors close in reverse order of the `aktor_start` calls, also when a later one was up first.
        for entry in started.drain(..) {
            let at = entries.partition_point(|other| other.id < entry.id);
            entries.insert(at, entry);
        }

        let root = actor.report.root;
        let lines = core::mem::take(&mut actor.report.started_at);
        state
            .report
            .started_at
            .extend(lines.into_iter().filter(|(id, _)| *id != root));
        state.report.actors.append(&mut actor.report.actors);
        state.report.failures.append(&mut actor.report.failures);
        state.report.forgotten += actor.report.forgotten;
        #[cfg(not(target_family = "wasm"))]
        state.running.append(&mut actor.running);
        #[cfg(aktor_works)]
        state.works.append(&mut actor.works);

        let ended_early = actor.ended_early.take();
        let hook = actor.shutdown_hook.take();
        #[cfg(aktor_dedicated)]
        let closing = actor.closing.take();
        let registered = state.runners.remove(&registration);
        state.joined.push(own.signals.clone());

        own.joined.get_or_init(|| owner.clone());
        self.stop_on_drop = false;
        drop((actor, state, started, entries));

        // The last handle to a group can run user code, so drop these without the locks.
        #[cfg(aktor_dedicated)]
        drop(closing);
        drop((hook, registered));

        if let Some(cause) = ended_early {
            self.killswitch().stop_with(cause);
        }
        true
    }
}

/// Held by the `aktor_start` future. Without it nobody gets the start error, so `on_failure` does.
pub struct StartCaller(Option<AktorKillSwitch>);
impl StartCaller {
    pub fn new(starting: AktorKillSwitch) -> Self {
        starting.reserve_runner_report();
        Self(Some(starting))
    }

    pub fn answered(mut self) {
        self.0 = None;
    }
}
impl Drop for StartCaller {
    fn drop(&mut self) {
        if let Some(starting) = &self.0 {
            starting.runner_dropped();
        }
    }
}
