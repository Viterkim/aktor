#[cfg(all(test, aktor_tokio))]
#[path = "../../tests/support/process.rs"]
mod test_process;

use super::shutdown::OwnerRegistration;
use super::*;
use crate::lock::lock;
use crate::panic::{Caught, dispose_with, panics_in};
use crate::setup::{group::AktorSetupGroup, run_cleanup};
#[cfg(aktor_shared_group)]
use crate::types::group::RegisterOwnerErr;
use crate::types::group::{ClaimListenerErr, RegisterShutdownErr, RegistrationErr};
use crate::{AktorGroupError, AktorProcess};
use er::*;

enum StopAction {
    WaitForListener,
    #[cfg(not(target_family = "wasm"))]
    NotifyUnstarted,
    PublishReport,
}

impl State {
    pub(super) fn stopping(&self) -> bool {
        self.report.stop_cause.is_some()
    }

    pub fn snapshot(&mut self) -> CloseRecord {
        if let Some(report) = &self.final_report {
            return (**report).clone();
        }

        if self.owner_report_lost {
            self.report.publication_lost();
        }

        let mut report = self.report.snapshot();
        report.hanging.extend(self.hanging_work().cloned());
        report
    }

    fn hanging_work(&self) -> impl Iterator<Item = &String> {
        #[cfg(aktor_works)]
        let works = self
            .works
            .values()
            .filter(|work| work.hangs())
            .map(|work| &work.name);
        #[cfg(aktor_dedicated)]
        let works = works.chain(self.workers.hanging());
        #[cfg(aktor_works)]
        return works;
        #[cfg(not(aktor_works))]
        core::iter::empty()
    }

    fn still_hanging(&self) -> impl Iterator<Item = &String> {
        let actors = self.report.actors.iter().filter(|actor| actor.hangs());
        #[cfg(not(target_family = "wasm"))]
        let actors = actors.filter(move |actor| {
            matches!(
                actor.kind,
                crate::AktorExecution::TokioLocal | crate::AktorExecution::BevyLocal
            ) || self.running.contains(&actor.id)
        });

        self.hanging_work().chain(actors.map(|actor| &actor.name))
    }

    fn runner_finished(&self) -> bool {
        self.closed_first && self.still_hanging().next().is_none()
    }

    pub fn freeze_report(&mut self) -> Arc<CloseRecord> {
        if let Some(report) = &self.final_report {
            return report.clone();
        }
        #[cfg(aktor_dedicated)]
        self.report_drop();

        let report = Arc::new(self.snapshot());
        self.final_report = Some(report.clone());
        report
    }

    fn record_for(
        &mut self,
        actor: crate::ActorId,
        input: AktorFailureInput,
    ) -> (crate::Delivery, Option<failures::Late>) {
        let closed = self.final_report.is_some();
        let (delivery, late) = self.report.record_for(actor, input, closed);
        if !closed && !self.stopping() {
            self.report.forget_old();
        }

        #[cfg(not(target_family = "wasm"))]
        {
            self.late_failure |= late.as_ref().is_some_and(|late| late.uncounted.is_none());
        }
        (delivery, late.map(failures::Late::new))
    }

    // Drop the result outside the lock. Dropping the last handle can wake a task.
    pub fn app(&self) -> Option<Controls> {
        self.parent.as_ref()?.group.upgrade()
    }

    fn claim_listener(&mut self) -> ErResult<(), ClaimListenerErr> {
        if self.finished {
            er_bail!(ClaimListenerErr::Stopped);
        }

        if self.listening {
            er_bail!(ClaimListenerErr::AlreadyListening);
        }

        self.listening = true;
        Ok(())
    }

    pub(super) fn check_registration(&self) -> ErResult<(), RegistrationErr> {
        if self.finished {
            er_bail!(RegistrationErr::Stopped);
        }
        if self.stopping() {
            er_bail!(RegistrationErr::Stopping);
        }
        if !self.listening {
            er_bail!(RegistrationErr::NotStarted);
        }

        Ok(())
    }

    fn stop_unstarted(&mut self) -> StopAction {
        self.finished = true;

        #[cfg(not(target_family = "wasm"))]
        if self.shutdown_hook.is_some() {
            self.callback_running = true;
            if self.observer == Observer::Startup {
                self.observer = Observer::RolledBack;
            }
            return StopAction::NotifyUnstarted;
        }

        StopAction::PublishReport
    }

    #[cfg(aktor_dedicated)]
    pub(super) fn rollback_without_listener(&mut self) -> bool {
        if self.listening || self.observer != Observer::Startup {
            return false;
        }

        self.stop_unstarted();
        true
    }
}

impl crate::start_context::GroupCreation {
    pub fn attach_runner(group: &AktorGroup, parent: &AktorKillSwitch) {
        let runner = group.killswitch();
        let app = &parent.control;

        let mut state = app.lock();
        if state.stopping() || state.finished {
            drop(state);
            #[cfg(aktor_works)]
            {
                runner.control.lock().refused_by = app.downgrade();
            }
            runner.stop_refused();
            return;
        }

        let registration = crate::ActorId::next();
        runner.control.lock().parent = Some(Parent {
            group: app.downgrade(),
            registration,
            joins: false,
        });
        #[cfg(aktor_dedicated)]
        if let Some(wake) = app.slow.get() {
            runner.control.slow.get_or_init(|| wake.clone());
        }
        state.runners.insert(registration, runner);
    }
}

impl AktorGroup {
    pub(crate) fn closes_to_app(&self) -> ErResult<(), AktorGroupError> {
        self.register_shutdown(OnClose::ToApp)
            .er_with(RegisterShutdownErr::public)
    }

    #[cfg(aktor_dedicated)]
    pub(crate) fn on_shutdown<Cleanup, Output, Mode>(
        &self,
        cleanup: Cleanup,
    ) -> ErResult<(), AktorGroupError>
    where
        Cleanup: FnOnce(CloseRecord) -> Output + Send + 'static,
        Output: crate::AktorCloseOutput<Mode>,
        Output::Future: Send + 'static,
    {
        self.register_shutdown(OnClose::Callback(Box::new(move |report| {
            Box::pin(async move { run_cleanup(cleanup(report).into_shutdown()).await })
        })))
        .er_with(RegisterShutdownErr::public)
    }

    #[cfg(target_family = "wasm")]
    pub(crate) fn on_shutdown<Cleanup, Output, Mode>(
        &self,
        cleanup: Cleanup,
    ) -> ErResult<(), AktorGroupError>
    where
        Cleanup: FnOnce(CloseRecord) -> Output + 'static,
        Output: crate::AktorCloseOutput<Mode>,
        Output::Future: 'static,
    {
        let cleanup = crate::kept::Kept::new(cleanup);
        self.register_shutdown(OnClose::Callback(Box::new(move |report: CloseRecord| {
            Box::pin(async move {
                let Some(cleanup) = cleanup.take() else {
                    crate::report::print_late(
                        "Aktor: the browser thread with this `on_close` trapped, so aktor skipped the callback",
                        &report.to_string(),
                    );
                    return;
                };
                run_cleanup(cleanup(report).into_shutdown()).await;
            })
        })))
        .er_with(RegisterShutdownErr::public)
    }

    fn register_shutdown(&self, hook: OnClose) -> ErResult<(), RegisterShutdownErr> {
        let mut state = self.control.lock();
        let error = if state.shutdown_hook.is_some() {
            Some(RegisterShutdownErr::AlreadyRegistered)
        } else if state.finished {
            Some(RegisterShutdownErr::Stopped)
        } else if state.stopping() {
            Some(RegisterShutdownErr::Stopping)
        } else {
            None
        };

        if let Some(error) = error {
            drop(state);
            let dropped = super::shutdown::contain_drop(
                hook,
                &self.killswitch(),
                crate::AktorFailureSource::ShutdownCallback,
            );
            return Err(er_new!(error).er_add(dropped));
        }

        state.shutdown_hook = Some(hook);
        Ok(())
    }

    #[cfg(aktor_shared_group)]
    pub(crate) fn register_owner(
        &mut self,
        OwnerRegistration { name, kind }: OwnerRegistration,
        owned: Box<dyn Owned>,
        outcome: impl Future<Output = OwnerOutcome> + Send + 'static,
    ) -> ErResult<(), AktorGroupError> {
        let mut entries = lock(&self.actors);
        let mut state = self.control.lock();

        let id = self.member.id;
        if let Err(reason) = state.check_registration() {
            state
                .report
                .attempt(id, &name, kind, crate::InitState::NeverEntered);
            return Err(reason)
                .er_with::<RegisterOwnerErr>(|reason| (&name, kind, *reason))
                .er_with(|error: &RegisterOwnerErr| error.reason.public());
        }

        state.report.register_attempt(id, &name, kind);

        let observer = self.killswitch();
        let observed: CloseFuture<Option<OwnerOutcome>> = Box::pin(async move {
            match Caught::new(outcome).await {
                Ok(mut result) => {
                    let now = Instant::now();
                    let mut state = observer.control.lock();
                    if state.closing_actor == Some(id) && state.deadline.is_some_and(|at| now >= at)
                    {
                        result.ran_past_grace = true;
                    }
                    if let Some(actor) = state.report.actor_mut(id) {
                        actor.owner_outcome(result);
                    }
                    Some(result)
                }
                Err(payload) => {
                    observer.driver_panicked(payload);
                    None
                }
            }
        });

        entries.push(Arc::new(Entry {
            id,
            owned,
            outcome: Mutex::new(Outcome::Waiting(observed)),
        }));

        Ok(())
    }

    #[cfg(test)]
    #[track_caller]
    pub(crate) fn with_grace(grace: Duration) -> Self {
        Self::new_group(crate::AktorLimit::For(grace), AktorProcess::KeepRunning)
    }

    #[track_caller]
    pub(crate) fn new_runner(grace: crate::AktorLimit) -> Self {
        let group = Self::new_group(grace, AktorProcess::KeepRunning);
        group.control.lock().report.is_runner = true;
        group
    }

    #[track_caller]
    pub(crate) fn new_group(grace: crate::AktorLimit, process: AktorProcess) -> Self {
        let state = State {
            run_polls: Some(0),
            ended_early: None,
            #[cfg(aktor_works)]
            works: Default::default(),
            #[cfg(aktor_works)]
            work_registration_closed: false,
            #[cfg(aktor_threads)]
            watching_tasks: false,
            #[cfg(aktor_dedicated)]
            workers: Default::default(),
            #[cfg(aktor_works)]
            refused_by: Default::default(),
            #[cfg(aktor_browser_threads)]
            idle: Vec::new(),
            #[cfg(aktor_browser_threads)]
            hosts: Vec::new(),
            #[cfg(aktor_browser_threads)]
            retry_worker: Default::default(),
            runners: Runners::new(),
            joined: Vec::new(),
            parent: None,
            closed_first: false,
            runner_report: Default::default(),
            report: crate::Recorder::default(),
            observer: Observer::Shutdown,
            final_report: None,
            #[cfg(not(target_family = "wasm"))]
            late_failure: false,
            listening: false,
            #[cfg(aktor_dedicated)]
            closing: None,
            deadline: None,
            #[cfg(not(target_family = "wasm"))]
            aborting: false,
            finished: false,
            callback_running: false,
            shutdown_hook: None,
            #[cfg(aktor_dedicated)]
            dropped: None,
            #[cfg(aktor_dedicated)]
            callback_thread: None,
            owner_report_lost: false,
            closing_actor: None,
            ending: None,
            #[cfg(not(target_family = "wasm"))]
            running: Vec::new(),
        };
        let root = state.report.root;
        let actors = Arc::new(Mutex::new(Vec::new()));

        let control = Controls::new(Control {
            joined: Default::default(),
            stopping: Default::default(),
            #[cfg(aktor_dedicated)]
            slow: Default::default(),
            #[cfg(aktor_dedicated)]
            task_runtime: Default::default(),
            state: Mutex::new(state),
            actors: Arc::downgrade(&actors),
            signals: Arc::new(Signals {
                stopping: watch::Signal::new(false),
                start_poll: watch::Signal::new(StartPoll::Gone),
                completed: watch::Signal::new(None),
                changed: watch::Signal::new(()),
            }),
            late_calls: Default::default(),
            failures: Default::default(),
            #[cfg(aktor_dedicated)]
            callers: Default::default(),
            grace,
            #[cfg(aktor_browser_threads)]
            thread: crate::threads::current_thread(),
            process: Default::default(),
            #[cfg(not(target_family = "wasm"))]
            main_waits: false.into(),
        });

        Self {
            stop_on_drop: false,
            process,
            #[cfg(aktor_dedicated)]
            backend: None,
            control,
            member: Member::new(root),
            actors,
        }
    }

    #[cfg(aktor_dedicated)]
    pub(crate) fn spawner(
        &self,
        backend: crate::owner::ThreadBackend,
    ) -> ErResult<crate::executor::Spawner, AktorGroupError> {
        match backend {
            #[cfg(aktor_tokio)]
            crate::owner::ThreadBackend::Tokio => {
                let runtime = super::shared::runtime().er(AktorGroupError::no_default_runtime)?;
                Ok(crate::executor::Spawner::Tokio(runtime))
            }
            #[cfg(aktor_std_thread)]
            crate::owner::ThreadBackend::Std => Ok(crate::executor::Spawner::Std),
        }
    }
}

#[cfg(all(feature = "testing", aktor_tokio, aktor_std_thread))]
impl crate::owner::ThreadBackend {
    pub fn for_group(group: &AktorGroup) -> ErResult<Self, crate::LaunchError> {
        group.backend.er(crate::AktorStartReason::NotStarted)
    }
}

#[cfg(not(target_family = "wasm"))]
#[derive(Er)]
struct GroupThreadErr;

impl AktorGroup {
    pub(crate) fn killswitch(&self) -> AktorKillSwitch {
        AktorKillSwitch {
            control: self.control.clone(),
            member: self.member,
        }
    }

    pub(crate) fn new_registration(&self) -> Self {
        Self {
            stop_on_drop: false,
            process: self.process,
            control: self.control.clone(),
            member: self.member,
            actors: self.actors.clone(),
            #[cfg(aktor_dedicated)]
            backend: self.backend,
        }
    }

    #[cfg(aktor_dedicated)]
    pub(crate) fn start(
        &mut self,
        backend: crate::owner::ThreadBackend,
    ) -> ErResult<(), AktorGroupError> {
        {
            let mut state = self.control.lock();
            state.claim_listener().er_with(ClaimListenerErr::public)?;
            state.closing = Some(Closing {
                backend,
                driver: Driver(self.new_registration()),
            });
        }

        self.backend = Some(backend);
        self.stop_on_drop = true;
        Ok(())
    }

    #[cfg(aktor_browser)]
    pub(crate) fn start(&mut self) -> ErResult<(), AktorGroupError> {
        let (closing, _launch_guard) = self.listen().er_with(ClaimListenerErr::public)?;

        self.stop_on_drop = true;

        #[cfg(aktor_browser_threads)]
        let closing = {
            let registration = crate::threads::track_group(self.killswitch().downgrade());
            async move {
                closing.await;
                drop(registration);
            }
        };
        wasm_bindgen_futures::spawn_local(closing);
        Ok(())
    }

    #[cfg(any(aktor_browser, test))]
    fn listen(
        &self,
    ) -> ErResult<(impl Future<Output = ()> + use<>, Arc<Driver>), ClaimListenerErr> {
        self.control.lock().claim_listener()?;

        let launch_guard = Arc::new(Driver(self.new_registration()));

        Ok((drive(launch_guard.clone()), launch_guard))
    }
}

async fn drive(driver: Arc<Driver>) {
    let group = &driver.0;
    let kill = group.killswitch();
    let closing = async {
        kill.wait_stopping().await;
        // The owner closes an actor that joined it. Finishing here would close the owner twice.
        if group.control.has_joined() {
            return;
        }

        shutdown::finish(group).await;
    };

    if let Err(payload) = Caught::new(closing).await {
        kill.driver_panicked(payload);
    }
}

#[cfg(aktor_dedicated)]
impl Closing {
    fn run(self, kill: &AktorKillSwitch) -> Option<CloseFuture<()>> {
        let Self { backend, driver } = self;
        let parked = Arc::new(Mutex::new(Some(Arc::new(driver))));

        let error = match closing_thread(backend, parked.clone()) {
            Ok(()) => return None,
            Err(error) => error,
        };
        kill.observe_failure(AktorFailureInput::from_tree(er_new!(
            crate::AktorFailureSource::GroupDriver,
            error
        )));
        let driver = lock(&parked).take()?;
        Some(Box::pin(async move {
            // This fallback can be running inside the very poll shutdown would wait for.
            {
                let mut state = driver.0.control.lock();
                state.run_polls = None;
                if state.observer == Observer::Startup && state.shutdown_hook.is_some() {
                    state.listening = false;
                }
            }
            drive(driver).await;
        }))
    }
}

#[cfg(aktor_dedicated)]
fn closing_thread(
    backend: crate::owner::ThreadBackend,
    parked: Arc<Mutex<Option<Arc<Driver>>>>,
) -> ErResult<(), GroupThreadErr> {
    let spawner = match backend {
        #[cfg(aktor_tokio)]
        crate::owner::ThreadBackend::Tokio => {
            crate::executor::Spawner::Tokio(super::shared::runtime().er(())?)
        }
        #[cfg(aktor_std_thread)]
        crate::owner::ThreadBackend::Std => crate::executor::Spawner::Std,
    };
    let closing = async move {
        let driver = lock(&parked).take();
        if let Some(driver) = driver {
            drive(driver).await;
        }
    };

    spawner.spawn_named("aktor group", closing).er(())
}

#[cfg(aktor_shared_group)]
impl AktorGroup {
    #[track_caller]
    pub(crate) fn track_member(&mut self) {
        self.control.lock().report.track_member(&mut self.member);
    }

    pub(crate) fn close_unopened(&self) {
        self.control.process.get_or_init(|| self.process);
        self.killswitch().stop_with(StopCause::Requested);
        self.finish_start(false);
    }
}
impl Drop for AktorGroup {
    fn drop(&mut self) {
        if self.stop_on_drop {
            self.killswitch().stop_with(StopCause::Requested);
        }
    }
}

impl crate::start_context::StartScope for AktorGroup {
    fn begin_start(&self, _: crate::start_context::GroupCreation) {
        self.control.lock().observer = Observer::Startup;
    }

    fn commit_start(&mut self) -> bool {
        if self.control.lock().joins_owner() {
            return self.join_owner();
        }

        let app;
        let mut state = self.control.lock();
        app = state.app();

        if state.check_registration().is_err()
            || is_stopping(&app)
            || state.report.failed_start_of(self.member.id).is_some()
        {
            return false;
        }

        self.control.process.get_or_init(|| self.process);
        state.observer = Observer::Shutdown;
        let ended_early = state.ended_early.take();
        drop(state);
        self.stop_on_drop = false;

        if let Some(cause) = ended_early {
            self.killswitch().stop_with(cause);
        }
        true
    }

    fn accept_failure(&self) -> impl Future<Output = CloseRecord> + 'static {
        let group = self.new_registration();
        let rollback: <Self as AktorSetupGroup>::Ready<CloseRecord> = Box::pin(async move {
            let kill = group.killswitch();
            kill.flush_failures().await;

            let observer = {
                let mut state = group.control.lock();
                if state.observer == Observer::Shutdown {
                    return state.snapshot();
                }
                state.shutdown_hook.take()
            };
            #[cfg(not(target_family = "wasm"))]
            let unstarted = observer.is_some() && {
                let state = group.control.lock();
                !state.listening && state.finished
            };
            super::shutdown::contain(
                || drop(observer),
                &kill,
                crate::AktorFailureSource::ShutdownCallback,
            );

            let report = group.control.lock().freeze_report();
            group.abandon_start(crate::start_context::GroupCreation);

            #[cfg(not(target_family = "wasm"))]
            if unstarted {
                group.control.lock().callback_running = false;
                kill.publish_stopped();
                kill.close_failure_queue();
            }
            (*report).clone()
        });
        rollback
    }

    fn abandon_start(&self, _: crate::start_context::GroupCreation) {
        self.finish_start(true);
    }
}

impl AktorGroup {
    fn finish_start(&self, abandoned: bool) {
        let kill = self.killswitch();
        let abandoned_runner = {
            let mut state = self.control.lock();
            #[cfg(not(target_family = "wasm"))]
            if state.observer == Observer::RolledBack && state.shutdown_hook.is_none() {
                state.finished = true;
                state.callback_running = false;
            }
            let runner = state.observer != Observer::Shutdown
                && state.report.is_runner
                && !state.joins_owner();
            state.observer = Observer::Shutdown;
            runner
        };
        if abandoned && abandoned_runner {
            kill.runner_dropped();
        }

        kill.set_start_poll(StartPoll::Gone);
        kill.resume_shutdown();
    }
}

#[derive(Clone)]
pub struct AktorKillSwitch {
    pub(super) control: Controls,
    pub(super) member: Member,
}
impl AktorKillSwitch {
    pub fn resume_shutdown(&self) {
        self.wake_waiting();
        #[cfg(not(target_family = "wasm"))]
        self.notify_unstarted();
    }

    pub fn limit(&self) -> crate::AktorLimit {
        self.control.grace
    }

    pub fn grace(&self) -> Option<Duration> {
        self.limit().duration()
    }

    pub fn set_start_poll(&self, poll: StartPoll) {
        self.control
            .signals
            .start_poll
            .send_catching(poll, |payload| self.driver_panicked(payload));
    }

    pub(crate) fn wait_until_closed(
        &self,
    ) -> impl Future<Output = CloseRecord> + Send + 'static + use<> {
        super::shutdown::published(self.control.completes())
    }

    pub fn is_closed(&self) -> bool {
        self.control.signals.completed.borrow().is_some()
    }

    #[cfg(not(target_family = "wasm"))]
    pub fn closed_by_main(&self) -> impl Future<Output = CloseRecord> + Send + 'static + use<> {
        let control = self.control.downgrade();
        let closed = self.closed_for_main();

        async move {
            #[cfg(aktor_tokio)]
            let spawned = tokio::task::try_id().is_some();
            #[cfg(not(aktor_tokio))]
            let spawned = false;

            if !spawned && let Some(control) = control.upgrade() {
                control.main_waits.store(true, Ordering::Release);
            }
            closed.await
        }
    }

    #[cfg(not(target_family = "wasm"))]
    pub fn closed_for_main(&self) -> impl Future<Output = CloseRecord> + Send + 'static + use<> {
        let closed = self.wait_until_closed();

        async {
            let report = closed.await;
            crate::report::flush_late(Instant::now() + crate::report::FINAL_GRACE).await;
            report
        }
    }

    pub fn unregister_finished_runner(&self) {
        let (app, registration) = {
            let state = self.control.lock();
            let Some(parent) = &state.parent else {
                return;
            };
            if !state.runner_finished() {
                return;
            }
            (parent.group.upgrade(), parent.registration)
        };
        let Some(app) = app else {
            return;
        };

        let removed = {
            let mut state = app.lock();
            if state.stopping() {
                None
            } else {
                state.runners.remove(&registration)
            }
        };
        drop(removed);
    }

    pub fn incomplete_shutdown(&self, mut report: CloseRecord) -> CloseRecord {
        let state = self.control.lock();
        if state.closed_first {
            let hanging: Vec<_> = state.still_hanging().collect();
            let hangs = |name: &String| hanging.contains(&name);

            report.actors.retain(|actor| hangs(&actor.name));
            report
                .failures
                .retain(|failure| failure.name().is_some_and(hangs));
            report.hanging.retain(hangs);
        }
        report
            .actors
            .retain(|actor| actor.incomplete_cleanup().is_some() || actor.ran_past_grace());
        #[cfg(aktor_works)]
        report
            .failures
            .retain(crate::RecordedFailure::is_overdue_work);
        #[cfg(not(aktor_works))]
        report.failures.clear();
        report
    }

    pub fn started_line(&self) -> Option<ErSrcLocation> {
        self.control.lock().report.started_line()
    }

    pub fn is_runner(&self) -> bool {
        self.control.lock().report.is_runner
    }

    pub fn asked_to_stop(&self) -> bool {
        let stopped_at = self.control.stopping.get();
        let mut closer = self.control.clone();

        // A starting actor can be two levels below the app.
        let mut parent = self.control.lock().app();
        while let Some(owner) = parent {
            if let Some(closed_at) = owner.stopping.get()
                && stopped_at.is_none_or(|at| at >= closed_at)
            {
                closer = owner.clone();
            }
            parent = owner.lock().app();
        }

        closer.lock().report.was_stopped()
    }

    pub fn late_call(&self, name: &str, operation: crate::AktorOperation) -> bool {
        if !self.is_closed() {
            return false;
        }

        if let Some(failure) = self.control.late_calls.first(name, operation) {
            self.report_failure(failure);
        }
        true
    }

    pub fn late_input(&self, name: &str, operation: crate::AktorOperation) {
        let calls = &self.control.late_calls;
        if let Some(failure) = calls.first_since(Instant::now(), name, operation) {
            self.report_failure(failure);
        }
    }

    pub fn completion(&self) -> impl Future<Output = ()> + Send + 'static + use<> {
        let mut completed = self.control.completes();

        async move {
            let _ = completed.wait_for(Option::is_some).await;
        }
    }

    #[cfg(aktor_works)]
    pub fn same_group(&self, other: &Self) -> bool {
        self.control.is(&other.control)
    }

    pub fn has_actor(&self, id: crate::ActorId) -> bool {
        self.control
            .lock()
            .report
            .actors
            .iter()
            .any(|actor| actor.id == id)
    }

    pub(crate) fn actor_id(&self) -> crate::ActorId {
        self.member.id
    }

    #[cfg(aktor_shared_group)]
    pub(crate) fn record_unstarted(&self, name: &str, kind: crate::AktorExecution) {
        self.control.lock().report.attempt(
            self.actor_id(),
            name,
            kind,
            crate::InitState::NeverEntered,
        );
    }

    #[cfg(any(aktor_shared_group, feature = "bevy"))]
    pub(crate) fn retirement_publisher_lost(&self) {
        self.control.lock().owner_report_lost = true;
    }

    pub(crate) fn init_evidence(&self, init: crate::InitState) {
        if let Some(attempt) = self.control.lock().report.actor_mut(self.actor_id()) {
            attempt.init = attempt.init.observed(init);
        }
    }

    #[cfg(aktor_works)]
    pub(crate) fn retire_self(&self) {
        {
            let mut state = self.control.lock();
            if state.observer == Observer::Startup {
                state
                    .ended_early
                    .get_or_insert(StopCause::Retired(self.actor_id()));
                return;
            }
        }

        self.stop_with(StopCause::Retired(self.actor_id()));
    }

    #[cfg(any(aktor_dedicated, aktor_browser_local))]
    pub(crate) fn is_startup_aborted(&self) -> bool {
        use StopCause::*;

        match self.control.lock().report.stop_cause {
            Some(Requested | Failure(_) | StartupFailure(_)) => true,
            None | Some(Retired(_)) => false,
        }
    }

    pub fn stop_refused(&self) {
        #[cfg(aktor_works)]
        self.close_work_registration();
        self.stop_with(StopCause::Requested);
    }

    pub(crate) fn stop_with(&self, cause: StopCause) {
        self.stop_by(self, cause);
    }

    pub(crate) fn stop_by(&self, closer: &Self, cause: StopCause) {
        let stop = self.begin_stop(&mut self.control.lock(), cause);
        if let Some(action) = stop {
            self.finish_stop(action, Some(closer));
        }
    }

    fn begin_stop(&self, state: &mut State, cause: StopCause) -> Option<StopAction> {
        if self.is_stopping() || state.finished {
            return None;
        }

        let now = self.stop_time();
        state.report.stop_cause = Some(cause);
        state.deadline = self.grace().map(|grace| {
            let app = state.app().and_then(|app| app.stopping.get().copied());
            shutdown_deadline(app.unwrap_or(now).min(now), grace)
        });
        self.control.stopping.get_or_init(|| now);

        let action = if state.listening {
            StopAction::WaitForListener
        } else {
            state.stop_unstarted()
        };

        Some(action)
    }

    fn finish_stop(&self, action: StopAction, closer: Option<&Self>) {
        #[cfg(aktor_dedicated)]
        if !matches!(action, StopAction::WaitForListener) {
            self.close_workers();
        }

        if let Some(closer) = closer {
            #[cfg(not(target_family = "wasm"))]
            match action {
                StopAction::WaitForListener | StopAction::NotifyUnstarted => {
                    super::native::watchdog(self);
                }
                StopAction::PublishReport => {}
            }

            #[cfg(aktor_dedicated)]
            let fallback = {
                let closing = self.control.lock().closing.take();
                closing.and_then(|closing| closing.run(self))
            };

            self.control
                .signals
                .stopping
                .send_catching(true, |payload| closer.driver_panicked(payload));

            // An actor can still be listening to the group it started in.
            let joined = core::mem::take(&mut self.control.lock().joined);
            for signals in joined {
                signals
                    .stopping
                    .send_catching(true, |payload| closer.driver_panicked(payload));
            }

            #[cfg(aktor_dedicated)]
            if let Some(closing) = fallback.and_then(|closing| self.defer_shutdown(closing)) {
                crate::executor::aktor_block_on(closing);
            }
        }

        match action {
            StopAction::WaitForListener => {}
            #[cfg(not(target_family = "wasm"))]
            StopAction::NotifyUnstarted => self.resume_shutdown(),
            StopAction::PublishReport => {
                self.close_failure_queue();
                self.publish_stopped();
            }
        }
    }

    #[cfg(aktor_dedicated)]
    fn defer_shutdown(&self, closing: CloseFuture<()>) -> Option<CloseFuture<()>> {
        if self
            .app()
            .control
            .lock()
            .workers
            .contains(std::thread::current().id())
        {
            if let Err(error) = super::start_reaper(move || {
                crate::executor::aktor_block_on(closing);
            }) {
                self.observe_failure(AktorFailureInput::from_tree(er_new!(
                    crate::AktorFailureSource::GroupDriver,
                    error
                )));
            }
            return None;
        }

        let Some(work) = crate::work::Work::blocking_shutdown(self) else {
            return Some(closing);
        };

        self.request_work_stop();
        work.request_stop();
        work.defer_shutdown(closing)
    }

    #[cfg(not(target_family = "wasm"))]
    fn notify_unstarted(&self) {
        let observer = {
            let mut state = self.control.lock();
            if state.listening
                || !state.finished
                || !state.callback_running
                || state.observer != Observer::Shutdown
            {
                return;
            }
            state.shutdown_hook.take()
        };
        let Some(observer) = observer else {
            return;
        };

        let notify = super::observer::notify_observer(self.clone(), Some(observer));
        if let Some(notification) =
            super::observer::dispatch_or_fail(self, crate::AktorFailureSource::GroupDriver, notify)
        {
            crate::executor::aktor_block_on(notification);
        }
    }

    pub(super) fn publish_stopped(&self) {
        self.control.publish(false);
    }

    pub(crate) fn wait_stopping(&self) -> impl Future<Output = ()> + Send + 'static + use<> {
        let mut stopping = watch::Receiver::<bool, Signals>::of(self.control.signals.clone());
        let requested = self.is_stopping();

        async move {
            if !requested {
                let _ = stopping.wait_for(|requested| *requested).await;
            }
        }
    }

    pub(crate) fn is_stopping(&self) -> bool {
        self.control.stopping.get().is_some()
    }

    pub fn failed_start(&self) -> Option<FailureId> {
        self.control.lock().report.failed_start()
    }

    pub fn was_stopped(&self) -> bool {
        self.control.lock().report.was_stopped()
    }

    pub fn failure_text(&self, id: FailureId) -> Option<String> {
        let failure = self.control.lock().report.failure(id).cloned()?;
        Some(failure.report())
    }

    pub(crate) fn startup_id(&self) -> Option<FailureId> {
        self.control.lock().report.failed_start_of(self.member.id)
    }

    pub(crate) fn fail_startup(&self, failure: AktorFailureInput) -> FailureId {
        self.record_failure(failure, true, |_| {}).0
    }

    pub(crate) fn fail(&self, failure: AktorFailureInput) -> FailureId {
        self.record_failure(failure, false, |_| {}).0
    }

    #[cfg(all(feature = "local", any(aktor_task, aktor_browser_local)))]
    pub(crate) fn startup_error(
        &self,
        actor: String,
        kind: crate::AktorExecution,
        message: ErSnapshot,
    ) -> FailureId {
        let phase = crate::AktorPhase::Start;
        self.fail_startup(AktorFailureInput::actor(actor, kind, phase, message))
    }

    #[cfg(aktor_browser_workers)]
    pub(crate) fn stop_startup(&self, id: FailureId) {
        let stop = {
            let mut state = self.control.lock();
            state.report.start_failed(self.member, id);
            self.begin_stop(&mut state, StopCause::StartupFailure(id))
        };
        if let Some(action) = stop {
            self.finish_stop(action, Some(self));
        }
    }

    pub fn problems(&self) -> Vec<String> {
        let failures = self.control.lock().report.failures.clone();
        failures
            .iter()
            .map(crate::RecordedFailure::report)
            .collect()
    }

    #[cfg(any(aktor_dedicated, aktor_browser_workers))]
    pub(crate) fn observe_failure(&self, failure: AktorFailureInput) -> FailureId {
        let (receipt, late) = self.control.lock().record_for(self.actor_id(), failure);
        if let Some(failure) = late {
            self.report_late_failure(failure);
        }
        receipt.0
    }

    pub(crate) fn record_failure(
        &self,
        failure: AktorFailureInput,
        startup: bool,
        before_stop: impl FnOnce(FailureId),
    ) -> crate::Delivery {
        self.record_loss(failure, startup, None, before_stop)
    }

    pub(crate) fn record_loss(
        &self,
        failure: AktorFailureInput,
        startup: bool,
        cause: Option<&SetOnce<crate::Delivery>>,
        before_stop: impl FnOnce(FailureId),
    ) -> crate::Delivery {
        self.record(failure, startup, false, cause, before_stop)
    }

    pub(super) fn record(
        &self,
        failure: AktorFailureInput,
        startup: bool,
        from_work: bool,
        cause: Option<&SetOnce<crate::Delivery>>,
        before_stop: impl FnOnce(FailureId),
    ) -> crate::Delivery {
        let (receipt, stop, late) = {
            let mut state = self.control.lock();
            let counts = failure.uncounted.is_none();
            let (receipt, late) = state.record_for(self.actor_id(), failure);
            let early = from_work && state.observer == Observer::Startup;
            if let Some(cause) = cause {
                cause.get_or_init(|| receipt.clone());
            }
            let id = receipt.0;
            if startup {
                state.report.start_failed(self.member, id);
            }
            let cause = StopCause::of(id, startup, counts);
            let stop = if early {
                state.ended_early.get_or_insert(cause);
                None
            } else {
                self.begin_stop(&mut state, cause)
            };
            (receipt, stop, late)
        };

        let result = crate::panic::catch(|| before_stop(receipt.0));
        if let Some(failure) = late {
            self.report_late_failure(failure);
        }
        if let Some(action) = stop {
            self.finish_stop(action, Some(self));
        }
        if let Err(payload) = result {
            crate::panic::resume(payload);
        }

        receipt
    }

    pub(crate) fn deadline(&self) -> Option<Instant> {
        self.control.lock().deadline
    }
}

impl Drop for Driver {
    fn drop(&mut self) {
        let group = &self.0;
        if group.control.has_joined() {
            return;
        }
        if !group.control.lock().listening || group.control.signals.completed.borrow().is_some() {
            return;
        }
        let kill = group.killswitch();
        let published = {
            let mut state = kill.control.lock();
            if state.final_report.is_none() {
                state.report.publication_lost();
                false
            } else {
                true
            }
        };
        if published {
            kill.fail(AktorFailureInput::from_tree(er_new!(
                crate::AktorFailureSource::GroupDriver,
                crate::report::LOST_REPORT
            )));
        }
        kill.stop_with(StopCause::Requested);
        #[cfg(target_family = "wasm")]
        {
            let group = group.new_registration();
            wasm_bindgen_futures::spawn_local(async move { super::shutdown::notify(&group).await });
        }
        #[cfg(not(target_family = "wasm"))]
        {
            let action = {
                let mut state = kill.control.lock();
                state.listening = false;
                state.stop_unstarted()
            };
            kill.finish_stop(action, None);
        }
    }
}

impl Drop for Control {
    fn drop(&mut self) {
        if self.joined.get().is_none() {
            self.publish(true);
        }

        let Signals {
            stopping,
            start_poll,
            completed,
            changed,
        } = &*self.signals;
        stopping.close();
        start_poll.close();
        completed.close();
        changed.close();

        if self.failures.get().is_some() {
            failures::forget_closed();
        }
    }
}

macro_rules! signals {
    ($($signal:ident: $value:ty),+) => {
        $(impl watch::Has<$value> for Signals {
            fn signal(&self) -> &watch::Signal<$value> {
                &self.$signal
            }
        })+
    };
}
signals!(
    stopping: bool,
    start_poll: StartPoll,
    completed: Option<Arc<CloseRecord>>,
    changed: ()
);

impl Control {
    pub fn completes(&self) -> watch::Receiver<Option<Arc<CloseRecord>>, Signals> {
        watch::Receiver::of(self.signals.clone())
    }

    pub fn changes(&self) -> watch::Receiver<(), Signals> {
        watch::Receiver::of(self.signals.clone())
    }

    pub fn process(&self) -> AktorProcess {
        self.process
            .get()
            .copied()
            .unwrap_or(AktorProcess::KeepRunning)
    }

    fn publish(&self, driver_lost: bool) {
        if self.signals.completed.borrow().is_some() {
            return;
        }

        let report = {
            let mut state = self.lock();
            if driver_lost && state.final_report.is_none() {
                state.report.publication_lost();
            }

            state.freeze_report()
        };

        let parent = self
            .lock()
            .parent
            .as_ref()
            .map(|parent| (parent.group.upgrade(), parent.registration));
        if let Some((Some(group), registration)) = parent {
            let mut state = group.lock();
            if !state.stopping() {
                let mut runner = self.lock();
                runner.closed_first = true;
                let finished = runner.runner_finished();
                drop(runner);

                if finished {
                    let removed = state.runners.remove(&registration);
                    drop(state);
                    drop(removed);
                }
            }
        } else if parent.is_none() && self.process() == AktorProcess::KeepRunning {
            self.late_calls.finish();
        }

        #[cfg(aktor_dedicated)]
        {
            self.publish_calls(report);
            self.check_stops();
        }
        #[cfg(not(aktor_dedicated))]
        self.signals
            .completed
            .send_catching(Some(report), |payload| self.caught(payload));
    }

    #[cold]
    pub fn caught(&self, payload: crate::waker::Payload) {
        let record = |payload: &_| {
            let failure = er_new!(crate::AktorFailureSource::GroupDriver, panics_in(payload));
            let late = {
                let mut state = self.lock();
                let root = state.report.root;

                state
                    .record_for(root, AktorFailureInput::from_tree(failure))
                    .1
            };

            if let Some(failure) = late {
                failure.report();
            }
        };

        record(&payload);
        dispose_with(payload, record);
    }

    pub fn lock(&self) -> parking_lot::MutexGuard<'_, State> {
        let state = lock(&self.state);

        // The actor can join its owner while we wait for the lock.
        match self.joined.get() {
            Some(owner) => {
                drop(state);
                owner.lock()
            }
            None => state,
        }
    }
}

pub fn is_stopping(app: &Option<Controls>) -> bool {
    app.as_ref().is_some_and(|app| app.stopping.get().is_some())
}

// Tokio's timers can panic near the maximum `Instant`.
pub fn shutdown_deadline(now: Instant, grace: Duration) -> Instant {
    now + grace.min(shutdown::MAX_DELAY)
}

shows! {
    [] AktorGroup;
    [] AktorKillSwitch;
}

#[cfg(all(test, not(target_family = "wasm")))]
mod tests {
    use super::*;

    #[tokio::test]
    async fn dropped_driver_publishes() -> ErTest {
        let group = AktorGroup::with_grace(Duration::from_secs(5));
        let (sent, callback) = tokio::sync::oneshot::channel();
        group
            .on_shutdown(move |report| {
                sent.send(report.to_string()).unwrap();
            })
            .er_test()?;
        let (driver, launching) = group.listen().er_test()?;
        drop(launching);
        drop(driver);

        group.killswitch().stop_with(StopCause::Requested);
        let stopped = tokio::time::timeout(
            Duration::from_secs(1),
            group.killswitch().wait_until_closed(),
        )
        .await?;
        let report = stopped.to_string();
        assert_eq!(report.matches(crate::report::LOST_REPORT).count(), 1);
        assert_eq!(callback.await?, report);
        Ok(())
    }

    #[cfg(aktor_tokio)]
    #[tokio::test]
    async fn dropped_driver_ends_process() -> ErTest {
        if std::env::var_os("AKTOR_TEST_CASE").is_none() {
            let output = test_process::run_process(
                "group::impls::tests::dropped_driver_ends_process",
                "dropped driver",
            );
            let stdout = String::from_utf8_lossy(&output.stdout);
            let stderr = String::from_utf8_lossy(&output.stderr);

            assert_eq!(output.status.code(), Some(1), "{stderr}");
            assert!(stdout.contains(crate::report::LOST_REPORT), "{stdout}");

            return Ok(());
        }

        let grace = crate::AktorLimit::For(Duration::from_secs(2));
        let mut group = AktorGroup::new_group(grace, AktorProcess::Exit);
        group.on_shutdown(|report| println!("{report}")).er_test()?;
        let (driver, launching) = group.listen().er_test()?;
        assert!(crate::start_context::StartScope::commit_start(&mut group));
        drop(launching);
        drop(driver);

        group.killswitch().wait_until_closed().await;
        panic!("the dropped driver published instead of exiting");
    }

    #[test]
    fn close_now_without_driver_thread() {
        let app = Arc::new(crate::aktor_app(crate::AktorAppSetup {
            on_failure: Box::new(|(_, report)| eprintln!("{report}")),
            on_close: Box::new(|_| {}),
            grace: crate::AktorLimit::For(Duration::from_millis(50)),
            process: AktorProcess::KeepRunning,
        }));
        let inside = app.clone();
        let (sender, closed) = std::sync::mpsc::channel();
        let _body = crate::aktor_thread(
            &app,
            crate::AktorThreadSetup {
                name: "waits".into(),
                kind: crate::AktorThreadKind::Std,
                stops: crate::AktorStops::OnlyWithOwner,
                if_it_ends: crate::AktorIfItEnds::OwnerGoesOn,
                at_stop: crate::AktorAtStop::CanBeCut,
            },
            move |_| {
                crate::executor::FAIL_SPAWN.with(|setting| setting.set(Some("aktor group")));
                let closed = crate::executor::aktor_block_on(inside.close_now());
                sender.send(closed).unwrap();
            },
            |_| {},
        );

        let closed = closed.recv_timeout(Duration::from_secs(10)).unwrap();
        let report = closed.unwrap_err().1;
        assert!(report.contains("still running"), "{report}");
    }

    #[test]
    fn work_exit_without_driver_thread() {
        let app = crate::aktor_app(crate::AktorAppSetup {
            on_failure: Box::new(|(_, report)| eprintln!("{report}")),
            on_close: Box::new(|_| {}),
            grace: crate::AktorLimit::For(Duration::from_secs(5)),
            process: AktorProcess::KeepRunning,
        });
        drop(crate::aktor_thread(
            &app,
            crate::AktorThreadSetup {
                name: "last one".into(),
                kind: crate::AktorThreadKind::Std,
                stops: crate::AktorStops::OnlyWithOwner,
                if_it_ends: crate::AktorIfItEnds::OwnerCloses,
                at_stop: crate::AktorAtStop::CanBeCut,
            },
            |_| crate::executor::FAIL_SPAWN.with(|setting| setting.set(Some("aktor group"))),
            |_| {},
        ));

        let closed = crate::executor::aktor_block_on(app.closed());
        let report = closed.unwrap_err().1;
        assert!(report.contains("injected"), "{report}");
        assert!(!report.contains("still running"), "{report}");
    }

    #[cfg(aktor_tokio)]
    #[tokio::test]
    async fn releases_finished_tasks_and_runners() {
        use crate::{
            AktorAppSetup, AktorAtStop, AktorIfItEnds, AktorKind, AktorNew, AktorOnClose,
            AktorOwner, AktorRunnerSetup, AktorStart, AktorStops, AktorTaskKind, AktorTaskSetup,
        };

        let runtime = tokio::runtime::Handle::current();
        let app = crate::aktor_app(AktorAppSetup {
            on_failure: Box::new(|(_, report)| eprintln!("{report}")),
            on_close: Box::new(|_| {}),
            grace: crate::AktorLimit::For(Duration::from_secs(5)),
            process: AktorProcess::KeepRunning,
        });

        let mut handles = Vec::new();
        for _ in 0..200 {
            let chat = AktorNew {
                name: "chat".into(),
                kind: AktorKind::TokioTask {
                    runtime: runtime.clone(),
                },
                start: AktorStart::Ready(async || ()),
                end: (),
            };
            let room = crate::aktor_runner(AktorRunnerSetup::InApp {
                app: &app,
                on_close: AktorOnClose::ToApp,
            });
            let room = crate::aktor_start(room, chat).await.unwrap();

            let download = AktorTaskSetup {
                name: "download".into(),
                kind: AktorTaskKind::Tokio(runtime.clone()),
                stops: AktorStops::WhenDropped,
                if_it_ends: AktorIfItEnds::OwnerGoesOn,
                at_stop: AktorAtStop::CanBeCut,
            };
            let forever = |_| core::future::pending::<()>();
            let download = crate::aktor_task(&app, download, forever, |_| {});
            handles.push((room, download));
        }

        let kill = AktorOwner::owner(&app);
        let (tasks, rooms) = {
            let state = kill.control.lock();
            let tasks: Vec<_> = state.works.values().map(Arc::downgrade).collect();
            let rooms = state.runners.values().map(|room| room.downgrade());
            (tasks, rooms.collect::<Vec<_>>())
        };
        let live = || {
            let tasks = tasks.iter().filter(|task| task.strong_count() > 0);
            let rooms = rooms.iter().filter(|room| room.is_alive());
            (tasks.count(), rooms.count())
        };

        handles.truncate(2);
        let begin = Instant::now();
        while live() != (2, 2) && begin.elapsed() < Duration::from_secs(10) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(live(), (2, 2));

        drop(app.close_now().await);
    }

    #[test]
    fn shutdown_without_driver_thread() -> ErTest {
        #[cfg(aktor_tokio)]
        let backend = crate::owner::ThreadBackend::Tokio;
        #[cfg(not(aktor_tokio))]
        let backend = crate::owner::ThreadBackend::Std;
        let mut group = AktorGroup::with_grace(Duration::from_secs(5));
        group.start(backend).er_test()?;

        crate::executor::FAIL_SPAWN.with(|setting| setting.set(Some("aktor group")));
        group.killswitch().stop_with(StopCause::Requested);
        crate::executor::FAIL_SPAWN.with(|setting| setting.set(None));

        let report = crate::executor::aktor_block_on(group.killswitch().wait_until_closed());
        assert!(report.to_string().contains("injected"), "{report}");
        Ok(())
    }
}
