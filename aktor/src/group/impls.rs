#[cfg(all(test, feature = "tokio", not(target_family = "wasm")))]
#[path = "../../tests/support/process.rs"]
mod test_process;

use super::shutdown::OwnerRegistration;
use super::shutdown::bounded;
use super::*;
use crate::AktorGroupError;
#[cfg(not(target_family = "wasm"))]
use crate::AktorProcess;
#[cfg(all(
    feature = "wasm_threads",
    target_family = "wasm",
    target_feature = "atomics"
))]
use crate::panic::panic_tree;
#[cfg(aktor_shared_group)]
use crate::types::group::RegisterOwnerErr;
use crate::types::group::{ClaimListenerErr, RegistrationErr};
use er::*;

enum StopAction {
    WaitForListener,
    #[cfg(not(target_family = "wasm"))]
    NotifyUnstarted,
    PublishReport,
}

impl State {
    pub fn snapshot(&mut self) -> AktorShutdownReport {
        if let Some(report) = &self.final_report {
            return (**report).clone();
        }

        if self.owner_report_lost {
            self.report.publication_lost();
        }
        self.report.snapshot()
    }

    pub fn freeze_report(&mut self) -> Arc<AktorShutdownReport> {
        if let Some(report) = &self.final_report {
            return report.clone();
        }

        let report = Arc::new(self.snapshot());
        self.final_report = Some(report.clone());
        report
    }

    fn record_for(
        &mut self,
        actor: crate::ActorId,
        input: AktorFailureInput,
    ) -> (crate::Delivery, Option<crate::AktorFailure>) {
        if self.final_report.is_none() {
            return (self.report.record_for(actor, input), None);
        }

        #[cfg(not(target_family = "wasm"))]
        {
            self.late_failure = true;
        }
        let failure = self.report.failure_record(actor, input);
        (failure.delivery.clone(), Some(failure))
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
        if self.deadline.is_some() {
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
}

impl crate::start_context::GroupCreation {
    pub fn attach_runner(group: &AktorGroup, parent: &AktorKillSwitch) -> bool {
        let runner = group.killswitch();
        let app = match &parent.control.lock().parent {
            Some(parent) => parent.group.upgrade(),
            None => Some(parent.control.clone()),
        };
        let Some(app) = app else {
            runner.stop_with(StopCause::Requested);
            return false;
        };

        let mut state = app.lock();
        if state.deadline.is_some() || state.finished {
            drop(state);
            runner.stop_with(StopCause::Requested);
            return false;
        }

        let registration = crate::ActorId::next();
        runner.control.lock().parent = Some(Parent {
            group: Arc::downgrade(&app),
            registration,
        });
        state.runners.0.insert(registration, runner);
        true
    }
}

impl AktorGroup {
    #[cfg(all(
        not(target_family = "wasm"),
        any(test, feature = "tokio", feature = "std_thread")
    ))]
    pub(crate) fn on_shutdown<Cleanup, Output, Mode>(
        &self,
        cleanup: Cleanup,
    ) -> ErResult<(), AktorGroupError>
    where
        Cleanup: FnOnce(AktorShutdownReport) -> Output + Send + 'static,
        Output: crate::AktorShutdownOutput<Mode>,
        Output::Future: Send + 'static,
    {
        self.register_shutdown(Box::new(move |report| {
            Box::pin(async move { cleanup(report).into_shutdown().await })
        }))
        .er_with(crate::types::group::RegisterShutdownErr::public)
    }

    #[cfg(target_family = "wasm")]
    pub(crate) fn on_shutdown<Cleanup, Output, Mode>(
        &self,
        cleanup: Cleanup,
    ) -> ErResult<(), AktorGroupError>
    where
        Cleanup: FnOnce(AktorShutdownReport) -> Output + 'static,
        Output: crate::AktorShutdownOutput<Mode>,
        Output::Future: 'static,
    {
        self.register_shutdown(Box::new(move |report| {
            Box::pin(async move { cleanup(report).into_shutdown().await })
        }))
        .er_with(crate::types::group::RegisterShutdownErr::public)
    }

    #[cfg(any(
        test,
        target_family = "wasm",
        feature = "tokio",
        feature = "std_thread"
    ))]
    fn register_shutdown(
        &self,
        hook: ShutdownObserver,
    ) -> ErResult<(), crate::types::group::RegisterShutdownErr> {
        use crate::types::group::RegisterShutdownErr;

        let state = self.control.lock();
        #[cfg(not(target_family = "wasm"))]
        let mut state = state;
        #[cfg(not(target_family = "wasm"))]
        let registered = state.shutdown_hook.is_some();
        #[cfg(target_family = "wasm")]
        let registered = self.shutdown_hook.borrow().is_some();
        let error = if registered {
            Some(RegisterShutdownErr::AlreadyRegistered)
        } else if state.finished {
            Some(RegisterShutdownErr::Stopped)
        } else if state.deadline.is_some() {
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

        #[cfg(not(target_family = "wasm"))]
        {
            state.shutdown_hook = Some(hook);
        }
        #[cfg(target_family = "wasm")]
        {
            *self.shutdown_hook.borrow_mut() = Some(hook);
        }
        Ok(())
    }

    #[cfg(aktor_shared_group)]
    pub(crate) fn register_owner(
        &mut self,
        OwnerRegistration { name, kind, stuck }: OwnerRegistration,
        start: Action,
        cancel: Cancel,
        give_up: Option<GiveUp>,
        outcome: CloseFuture,
    ) -> ErResult<(), AktorGroupError> {
        #[cfg(not(target_family = "wasm"))]
        let mut entries = self
            .actors
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        #[cfg(target_family = "wasm")]
        let mut entries = self.actors.borrow_mut();
        let mut state = self.control.lock();

        let id = self.startup_failure.member.0;
        if let Err(reason) = state.check_registration() {
            state
                .report
                .attempt(id, &name, kind, crate::InitState::NeverEntered);
            return Err(reason)
                .er_with(|reason| (&name, kind, *reason))
                .er_with(|error: &RegisterOwnerErr| error.reason.public());
        }

        state
            .report
            .attempt(id, &name, kind, crate::InitState::Unknown)
            .owner = Some(crate::AktorOwnerOutcome {
            retirement: crate::OwnerExit::StillRunning,
            ran_past_grace: false,
        });
        state.registered += 1;

        let observer = self.killswitch();
        let observed: CloseFuture<Option<OwnerOutcome>> = Box::pin(async move {
            use futures_util::FutureExt;
            let result = match std::panic::AssertUnwindSafe(outcome).catch_unwind().await {
                Ok(mut result) => {
                    let mut state = observer.control.lock();
                    if let Some(actor) = state.report.actor_mut(id) {
                        match actor.retirement() {
                            Some(crate::OwnerExit::EndNotStarted) => {}
                            Some(crate::OwnerExit::Terminated) => {
                                result.retirement = crate::OwnerExit::Terminated;
                                actor.owner_outcome(result.clone());
                            }
                            _ => actor.owner_outcome(result.clone()),
                        }
                    }
                    Some(result)
                }
                Err(payload) => {
                    observer.driver_panicked(payload);
                    None
                }
            };
            observer.control.application_changed.send_replace(());
            result
        });

        entries.push(Entry {
            stuck,
            id,
            start: Some(start),
            cancel,
            give_up,
            outcome: futures_util::FutureExt::shared(observed),
        });
        drop(state);
        drop(entries);
        self.control.application_changed.send_replace(());

        Ok(())
    }

    /// How long each actor gets to stop, one at a time.
    /// Unrepresentable deadlines clamp to the clock's last supported instant.
    #[cfg(any(test, target_family = "wasm"))]
    pub(crate) fn with_grace(grace: Duration) -> Self {
        Self::new_group(
            grace,
            #[cfg(not(target_family = "wasm"))]
            AktorProcess::KeepRunning,
        )
    }

    pub(crate) fn new_group(
        grace: Duration,
        #[cfg(not(target_family = "wasm"))] process: AktorProcess,
    ) -> Self {
        let state = State {
            runners: Runners::default(),
            parent: None,
            report: crate::Recorder::default(),
            observer: Observer::Shutdown,
            final_report: None,
            #[cfg(not(target_family = "wasm"))]
            late_failure: false,
            listening: false,
            deadline: None,
            #[cfg(not(target_family = "wasm"))]
            hard_deadline: None,
            #[cfg(not(target_family = "wasm"))]
            aborting: false,
            finished: false,
            #[cfg(not(target_family = "wasm"))]
            callback_running: false,
            #[cfg(not(target_family = "wasm"))]
            shutdown_hook: None,
            owner_report_lost: false,
            owner_deadlines: Default::default(),
            registered: 0,
            #[cfg(not(target_family = "wasm"))]
            running: Vec::new(),
        };
        let root = state.report.root;

        // The page's signals keep a panicking waker in this group's report. tokio's watch has no
        // room for a recorder, a panic there unwinds out of the send.
        #[cfg(all(
            feature = "wasm_threads",
            target_family = "wasm",
            target_feature = "atomics"
        ))]
        let control = Arc::new_cyclic(|control| Control {
            stopping: AtomicBool::new(false),
            state: Mutex::new(state),
            changed: watch::channel(None, signal_recorder(control, root)).0,
            completed: watch::channel(None, signal_recorder(control, root)).0,
            grace,
            application_changed: watch::channel((), signal_recorder(control, root)).0,
        });
        #[cfg(not(all(
            feature = "wasm_threads",
            target_family = "wasm",
            target_feature = "atomics"
        )))]
        let control = Arc::new(Control {
            stopping: AtomicBool::new(false),
            state: Mutex::new(state),
            changed: watch::channel(None).0,
            completed: watch::channel(None).0,
            grace,
            #[cfg(not(target_family = "wasm"))]
            process,
            application_changed: watch::channel(()).0,
        });

        Self {
            stop_on_drop: false,
            #[cfg(aktor_dedicated)]
            supervisor: None,
            control,
            startup_failure: crate::start_context::Registration::new(root),
            #[cfg(not(target_family = "wasm"))]
            actors: Arc::new(Mutex::new(Vec::new())),
            #[cfg(target_family = "wasm")]
            actors: Rc::new(RefCell::new(Vec::new())),
            #[cfg(target_family = "wasm")]
            shutdown_hook: Rc::new(RefCell::new(None)),
        }
    }

    #[cfg(all(
        any(feature = "tokio", feature = "std_thread"),
        not(target_family = "wasm")
    ))]
    pub(crate) fn spawner(
        &self,
        backend: crate::owner::ThreadBackend,
    ) -> ErResult<crate::executor::Spawner, AktorGroupError> {
        match backend {
            #[cfg(feature = "tokio")]
            crate::owner::ThreadBackend::Tokio => {
                let runtime = match &self.supervisor {
                    Some(crate::executor::Spawner::Tokio(runtime)) => runtime.clone(),
                    #[cfg(feature = "std_thread")]
                    Some(crate::executor::Spawner::Std) => {
                        super::shared::runtime().er(AktorGroupError::no_default_runtime)?
                    }
                    None => super::shared::runtime().er(AktorGroupError::no_default_runtime)?,
                };
                Ok(crate::executor::Spawner::Tokio(runtime))
            }
            #[cfg(feature = "std_thread")]
            crate::owner::ThreadBackend::Std => Ok(crate::executor::Spawner::Std),
        }
    }
}

#[cfg(all(
    feature = "testing",
    feature = "tokio",
    feature = "std_thread",
    not(target_family = "wasm")
))]
impl crate::owner::ThreadBackend {
    pub fn for_group(group: &AktorGroup) -> ErResult<Self, crate::LaunchError> {
        match &group.supervisor {
            Some(crate::executor::Spawner::Tokio(_)) => Ok(Self::Tokio),
            Some(crate::executor::Spawner::Std) => Ok(Self::Std),
            None => er_bail!(crate::LaunchError::new(crate::AktorStartReason::NotStarted)),
        }
    }
}

/// Records a waker panic from one of the page's group signals. `record_for` only takes the state
/// lock and sends nothing, so it can't run back into the send that's waking.
#[cfg(all(
    feature = "wasm_threads",
    target_family = "wasm",
    target_feature = "atomics"
))]
fn signal_recorder(control: &std::sync::Weak<Control>, root: crate::ActorId) -> watch::Record {
    let control = control.clone();

    Box::new(move |payload| {
        // Only the group's own drop outlives it, and its report went with it.
        let Some(control) = control.upgrade() else {
            return;
        };
        let failure = er_new!(crate::AktorFailureSource::GroupDriver, panic_tree(payload));
        let (_, late) = control
            .lock()
            .record_for(root, AktorFailureInput::from_tree(failure));

        if let Some(failure) = late {
            crate::report::report_after_callback(&failure);
        }
    })
}

#[cfg(not(target_family = "wasm"))]
#[derive(Er)]
struct GroupThreadErr;

impl AktorGroup {
    #[cfg(all(feature = "std_thread", not(target_family = "wasm")))]
    pub(crate) fn start_standard(&mut self) -> ErResult<(), AktorGroupError> {
        let (closing, _launch_guard) = self.listen().er_with(ClaimListenerErr::public)?;

        if let Err(error) = crate::executor::Spawner::Std
            .spawn_named("aktor group", async move {
                closing.await;
            })
            .er::<GroupThreadErr>(())
        {
            return Err(self.killswitch().start_failed(error));
        }

        self.supervisor = Some(crate::executor::Spawner::Std);
        self.stop_on_drop = true;
        Ok(())
    }

    pub(crate) fn check_started(&self) -> ErResult<(), AktorGroupError> {
        self.control
            .lock()
            .check_registration()
            .er_with(RegistrationErr::public)
    }

    pub(crate) fn killswitch(&self) -> AktorKillSwitch {
        AktorKillSwitch {
            control: self.control.clone(),
            startup_failure: self.startup_failure.clone(),
        }
    }

    pub(crate) fn new_registration(&self) -> Self {
        Self {
            stop_on_drop: false,
            control: self.control.clone(),
            startup_failure: self.startup_failure.clone(),
            actors: self.actors.clone(),
            #[cfg(aktor_dedicated)]
            supervisor: self.supervisor.clone(),
            #[cfg(target_family = "wasm")]
            shutdown_hook: self.shutdown_hook.clone(),
        }
    }

    #[cfg(any(all(feature = "tokio", not(target_family = "wasm")), aktor_browser))]
    /// Start shutdown handling with defaults.
    pub(crate) fn start(&mut self) -> ErResult<(), AktorGroupError> {
        #[cfg(target_family = "wasm")]
        {
            self.start_browser()
        }
        #[cfg(all(
            any(feature = "tokio", feature = "wasm_browser_workers"),
            not(target_family = "wasm")
        ))]
        {
            self.start_native()
        }
        #[cfg(all(
            not(any(feature = "tokio", feature = "wasm_browser_workers")),
            not(target_family = "wasm")
        ))]
        {
            er_bail!(AktorGroupError::NoDefaultRuntime)
        }
    }

    #[cfg(all(
        any(feature = "tokio", feature = "wasm_browser_workers"),
        not(target_family = "wasm")
    ))]
    fn start_native(&mut self) -> ErResult<(), AktorGroupError> {
        let (closing, _launch_guard) = self.listen().er_with(ClaimListenerErr::public)?;

        // Shutdown keeps going on the shared aktor thread after the caller's runtime is gone.
        let runtime: ErResult<_, GroupThreadErr> = (|| {
            #[cfg(all(test, feature = "tokio"))]
            if crate::executor::FAIL_SPAWN.with(|setting| setting.get()) == Some("aktor group") {
                er_bail!(GroupThreadErr, "injected scheduling failure");
            }

            let runtime = super::shared::runtime().er(())?;

            runtime.spawn(async move {
                closing.await;
            });
            #[cfg(feature = "tokio")]
            {
                self.supervisor = Some(crate::executor::Spawner::Tokio(runtime));
            }
            Ok(())
        })();

        match runtime {
            Ok(()) => {
                self.stop_on_drop = true;
                Ok(())
            }
            Err(error) => Err(self.killswitch().start_failed(error)),
        }
    }

    #[cfg(aktor_browser)]
    /// Start shutdown handling on the browser executor.
    fn start_browser(&mut self) -> ErResult<(), AktorGroupError> {
        let (closing, _launch_guard) = self.listen().er_with(ClaimListenerErr::public)?;

        self.stop_on_drop = true;

        wasm_bindgen_futures::spawn_local(async move {
            closing.await;
        });
        Ok(())
    }

    #[cfg(any(not(target_family = "wasm"), aktor_browser))]
    fn listen(
        &self,
    ) -> ErResult<(impl Future<Output = ()> + use<>, DriverRef<Driver>), ClaimListenerErr> {
        self.control.lock().claim_listener()?;

        let group = self.new_registration();
        let kill = self.killswitch();
        let launch_guard = DriverRef::new(Driver(self.new_registration()));
        let driving = launch_guard.clone();
        let recording = self.killswitch();
        let closing = async move {
            use futures_util::{StreamExt, stream::FuturesUnordered};

            let mut changed = kill.control.application_changed.subscribe();
            let mut observed = 0;
            let mut pending = FuturesUnordered::new();
            while !kill.is_stopping() {
                {
                    #[cfg(not(target_family = "wasm"))]
                    let entries = group.actors.lock().unwrap_or_else(|e| e.into_inner());
                    #[cfg(target_family = "wasm")]
                    let entries = group.actors.borrow();
                    for entry in &entries[observed..] {
                        pending.push(entry.outcome.clone());
                    }
                    observed = entries.len();
                }
                tokio::select! {
                    _ = kill.wait_stopping() => break,
                    _ = changed.changed() => {},
                    _ = pending.next(), if !pending.is_empty() => {},
                }
            }
            drop(pending);
            shutdown::finish(group).await
        };

        // The executor would drop a panic from here unseen. The guard lives out here so the panic
        // is in the report before the driver's drop calls the report lost, like `finish` does it.
        let closing = async move {
            use futures_util::FutureExt;

            let _driver = driving;
            if let Err(payload) = std::panic::AssertUnwindSafe(closing).catch_unwind().await {
                recording.driver_panicked(payload);
            }
        };
        Ok((closing, launch_guard))
    }
}
#[cfg(aktor_shared_group)]
impl AktorGroup {
    pub(crate) fn track_member(&mut self) -> crate::ActorId {
        let id = crate::ActorId::next();
        self.startup_failure.push(id);
        id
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
        let mut state = self.control.lock();
        if state.check_registration().is_err()
            || state
                .parent
                .as_ref()
                .and_then(|parent| parent.group.upgrade())
                .is_some_and(|parent| parent.stopping.load(Ordering::Acquire))
            || self.killswitch().startup_id().is_some()
        {
            return false;
        }
        state.observer = Observer::Shutdown;
        drop(state);
        self.stop_on_drop = false;
        true
    }

    fn accept_failure(&self, report: AktorShutdownReport) -> AktorShutdownReport {
        #[cfg(not(target_family = "wasm"))]
        let observer = self.control.lock().shutdown_hook.take();
        #[cfg(target_family = "wasm")]
        let observer = self.shutdown_hook.borrow_mut().take();

        let kill = self.killswitch();
        #[cfg(not(target_family = "wasm"))]
        let unstarted = observer.is_some() && {
            let state = self.control.lock();
            !state.listening && state.finished
        };
        let dropped = super::shutdown::contain_drop(
            observer,
            &kill,
            crate::AktorFailureSource::ShutdownCallback,
        );
        self.abandon_start(crate::start_context::GroupCreation);
        #[cfg(not(target_family = "wasm"))]
        if unstarted {
            self.control.lock().callback_running = false;
            kill.publish_stopped();
        }
        if dropped.is_empty() {
            report
        } else {
            self.control.lock().report.snapshot()
        }
    }

    fn abandon_start(&self, _: crate::start_context::GroupCreation) {
        #[cfg(not(target_family = "wasm"))]
        let kill = self.killswitch();
        {
            let mut state = self.control.lock();
            state.observer = Observer::Shutdown;
        }
        self.control.application_changed.send_replace(());
        #[cfg(not(target_family = "wasm"))]
        kill.notify_unstarted();
    }
}

#[derive(Clone)]
pub struct AktorKillSwitch {
    pub(super) control: Arc<Control>,
    pub(super) startup_failure:
        crate::start_context::Registration<Arc<std::sync::OnceLock<FailureId>>>,
}
impl AktorKillSwitch {
    pub(crate) fn wait_until_closed(
        &self,
    ) -> impl Future<Output = AktorShutdownReport> + Send + 'static + use<> {
        super::shutdown::published(self.control.completed.subscribe())
    }

    pub fn is_runner(&self) -> bool {
        self.control.lock().parent.is_some()
    }

    pub fn completion(&self) -> impl Future<Output = ()> + Send + 'static + use<> {
        let mut completed = self.control.completed.subscribe();

        async move {
            while completed.borrow_and_update().is_none() {
                if completed.changed().await.is_err() {
                    return;
                }
            }
        }
    }

    #[cfg(aktor_dedicated)]
    pub fn same_group(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.control, &other.control)
    }

    pub(crate) fn actor_id(&self) -> crate::ActorId {
        self.startup_failure.member.0
    }

    #[cfg(aktor_shared_group)]
    pub(crate) fn validate_attempt(&self, name: &str, kind: crate::AktorExecution) {
        {
            let id = self.actor_id();
            self.control
                .lock()
                .report
                .attempt(id, name, kind, crate::InitState::NeverEntered);
        }
    }

    #[cfg(any(aktor_shared_group, feature = "bevy"))]
    pub(crate) fn retirement_publisher_lost(&self) {
        self.control.lock().owner_report_lost = true;
    }

    pub(crate) fn init_evidence(&self, init: crate::InitState) {
        if let Some(attempt) = self.control.lock().report.actor_mut(self.actor_id()) {
            attempt.init = attempt.init.observed(init);
        }
        if init == crate::InitState::Ready {
            self.control.application_changed.send_replace(());
        }
    }

    /// Stop the group cleanly on behalf of an actor retiring itself, without marking startup as
    /// externally aborted.
    #[cfg(any(
        all(
            any(feature = "tokio", feature = "std_thread"),
            not(target_family = "wasm")
        ),
        feature = "bevy",
        aktor_browser_local
    ))]
    pub(crate) fn retire_self(&self) {
        self.stop_with(StopCause::Retired(self.actor_id()));
    }

    /// Stopped from outside or failed while a `start` was still running. An actor retiring itself
    /// from its own `start` doesn't count.
    #[cfg(aktor_shared_group)]
    pub(crate) fn is_startup_aborted(&self) -> bool {
        let state = self.control.lock();
        matches!(
            state.report.stop_cause,
            Some(StopCause::Requested | StopCause::Failure(_) | StopCause::StartupFailure(_))
        )
    }

    pub(crate) fn stop_with(&self, cause: StopCause) {
        let stop = self.begin_stop(&mut self.control.lock(), cause);
        if let Some((deadline, action)) = stop {
            self.finish_stop(deadline, action, true);
        }
    }

    fn begin_stop(&self, state: &mut State, cause: StopCause) -> Option<(Instant, StopAction)> {
        if state.deadline.is_some() || state.finished {
            return None;
        }

        state.report.stop_cause = Some(cause);

        // The watchdog also covers a shutdown callback that blocks its executor.
        // Grace is per actor, a runner's members each get one like main's do. Main waits for its
        // runners first, so it adds the longest of their budgets.
        let budget = crate::report::shutdown_budget(
            self.control.grace,
            u32::try_from(state.registered).unwrap_or(u32::MAX),
        );
        let budget = if state.parent.is_some() {
            budget
        } else {
            let runners = state
                .runners
                .0
                .values()
                .map(AktorKillSwitch::runner_budget)
                .max()
                .unwrap_or_default();
            runners.saturating_add(budget)
        };
        let deadline = shutdown_deadline(Instant::now(), budget);

        state.deadline = Some(deadline);
        #[cfg(not(target_family = "wasm"))]
        {
            state.hard_deadline = Some(deadline);
        }
        self.control.stopping.store(true, Ordering::Release);

        let action = if state.listening {
            StopAction::WaitForListener
        } else {
            state.stop_unstarted()
        };

        Some((deadline, action))
    }

    #[cfg(not(target_family = "wasm"))]
    fn start_failed(&self, error: ErTree<GroupThreadErr>) -> ErTree<AktorGroupError> {
        let (deadline, action, first_stop, report) = {
            let mut state = self.control.lock();

            state.listening = false;
            let id = state.report.record(AktorFailureInput::from_tree(er_new!(
                crate::AktorFailureSource::GroupDriver,
                error
            )));
            state
                .report
                .stop_cause
                .get_or_insert(StopCause::StartupFailure(id));
            self.mark_startup(id);
            self.control.stopping.store(true, Ordering::Release);

            let first_stop = state.deadline.is_none();
            let deadline = *state
                .deadline
                .get_or_insert_with(|| shutdown_deadline(Instant::now(), self.control.grace));
            let action = state.stop_unstarted();

            (deadline, action, first_stop, state.report.snapshot())
        };

        self.finish_stop(deadline, action, first_stop);

        let shutdown = crate::report::summary(&report, None);
        AktorGroupError::StartFailed {
            report: Box::new(report),
        }
        .er_add(shutdown)
    }

    fn finish_stop(&self, deadline: Instant, action: StopAction, first_stop: bool) {
        if first_stop {
            #[cfg(not(target_family = "wasm"))]
            match action {
                StopAction::WaitForListener | StopAction::NotifyUnstarted => {
                    super::native::watchdog(self);
                }
                StopAction::PublishReport => {}
            }

            self.control.changed.send_replace(Some(deadline));
        }

        match action {
            StopAction::WaitForListener => {}
            #[cfg(not(target_family = "wasm"))]
            StopAction::NotifyUnstarted => {
                super::native::poke();
                self.control.application_changed.send_replace(());
                self.notify_unstarted();
            }
            StopAction::PublishReport => self.publish_stopped(),
        }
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
            let Some(observer) = state.shutdown_hook.take() else {
                return;
            };
            observer
        };
        let kill = self.clone();
        if let Some(notification) =
            super::observer::dispatch(self, crate::AktorFailureSource::GroupDriver, async move {
                super::observer::notify_observer(&kill, Some(observer)).await;
            })
        {
            crate::executor::block_on(notification);
        }
    }

    pub(super) fn publish_stopped(&self) {
        // Someone waiting for main's close may exit right away, the late lines go out first.
        // Runners skip it, a server can close a thousand of them.
        #[cfg(not(target_family = "wasm"))]
        if !self.is_runner() {
            crate::report::flush_late(crate::report::reserve(self.control.grace));
        }

        self.control.publish(false);

        #[cfg(not(target_family = "wasm"))]
        super::native::poke();
    }

    #[cfg(all(
        aktor_cross_core,
        any(
            all(any(feature = "tokio", feature = "bevy"), not(target_family = "wasm")),
            aktor_browser_local
        )
    ))]
    pub(crate) fn delivery(&self, id: FailureId) -> Option<crate::Delivery> {
        self.control
            .lock()
            .report
            .failure(id)
            .map(|failure| failure.delivery.clone())
    }

    pub(crate) fn wait_stopping(&self) -> impl Future<Output = ()> + Send + 'static + use<> {
        let control = Arc::downgrade(&self.control);
        let mut changed = self.control.changed.subscribe();

        async move {
            if control
                .upgrade()
                .is_some_and(|control| !control.stopping.load(Ordering::Acquire))
            {
                stopped(&mut changed).await;
            }
        }
    }

    pub(crate) fn is_stopping(&self) -> bool {
        self.control.stopping.load(Ordering::Acquire)
    }

    /// Runs `keep` only while the close report isn't final. The report freezes under the same
    /// lock, so whatever `keep` stores is decided together with it.
    #[cfg(any(aktor_dedicated, aktor_browser_local))]
    pub(crate) fn before_report(&self, keep: impl FnOnce()) {
        let state = self.control.lock();
        if state.final_report.is_none() {
            keep();
        }
    }

    pub(crate) fn has_startup_failure(&self) -> bool {
        self.startup_id().is_some_and(|id| {
            let state = self.control.lock();
            state.report.stop_cause == Some(StopCause::StartupFailure(id))
        })
    }

    pub(crate) fn startup_id(&self) -> Option<FailureId> {
        let (_, receipt) = &self.startup_failure.member;
        receipt.get().copied()
    }

    fn mark_startup(&self, id: FailureId) {
        for receipt in self.startup_failure.receipts() {
            receipt.get_or_init(|| id);
        }
    }

    pub(crate) fn fail_startup(&self, failure: AktorFailureInput) -> FailureId {
        self.record_failure(failure, true, |_| {}).0
    }

    pub(crate) fn fail(&self, failure: AktorFailureInput) -> FailureId {
        self.record_failure(failure, false, |_| {}).0
    }

    #[cfg(all(
        feature = "local",
        any(
            all(not(target_family = "wasm"), any(feature = "tokio", feature = "bevy")),
            aktor_browser_local
        )
    ))]
    pub(crate) fn startup_error(
        &self,
        actor: String,
        kind: crate::AktorExecution,
        message: ErSnapshot,
    ) -> FailureId {
        self.startup_error_with(actor, kind, message, |_| {})
    }

    #[cfg(any(
        all(
            feature = "local",
            any(
                all(not(target_family = "wasm"), any(feature = "tokio", feature = "bevy")),
                aktor_browser_local
            )
        ),
        all(
            feature = "wasm_threads",
            target_family = "wasm",
            target_feature = "atomics"
        )
    ))]
    pub(crate) fn startup_error_with(
        &self,
        actor: String,
        kind: crate::AktorExecution,
        message: ErSnapshot,
        before_stop: impl FnOnce(FailureId),
    ) -> FailureId {
        self.record_failure(
            AktorFailureInput::actor(actor, kind, crate::AktorPhase::Start, message),
            true,
            before_stop,
        )
        .0
    }

    #[cfg(all(
        feature = "wasm_browser_workers",
        target_family = "wasm",
        target_os = "unknown"
    ))]
    pub(crate) fn stop_startup(&self, id: FailureId) {
        let stop = {
            let mut state = self.control.lock();
            self.mark_startup(id);
            self.begin_stop(&mut state, StopCause::StartupFailure(id))
        };
        if let Some((deadline, action)) = stop {
            self.finish_stop(deadline, action, true);
        }
    }

    #[cfg(all(
        feature = "wasm_browser_workers",
        target_family = "wasm",
        target_os = "unknown"
    ))]
    pub(crate) fn observe_failure(&self, failure: AktorFailureInput) -> FailureId {
        let (receipt, late) = self.control.lock().record_for(self.actor_id(), failure);
        if let Some(failure) = late {
            crate::report::report_after_callback(&failure);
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
        cause: Option<&std::sync::OnceLock<crate::Delivery>>,
        before_stop: impl FnOnce(FailureId),
    ) -> crate::Delivery {
        self.record_keeping(failure, startup, cause, before_stop, || {})
            .0
    }

    /// Like `record_loss`, and `in_report` runs under the lock the report freezes with, only when
    /// the failure lands in the report. What it stores is decided together with the report, a
    /// late failure keeps nothing. What it returns is dropped by the caller, outside the lock, and
    /// a closure that didn't run is dropped here after the lock and the late diagnostic.
    pub(crate) fn record_keeping<R>(
        &self,
        failure: AktorFailureInput,
        startup: bool,
        cause: Option<&std::sync::OnceLock<crate::Delivery>>,
        before_stop: impl FnOnce(FailureId),
        in_report: impl FnOnce() -> R,
    ) -> (crate::Delivery, Option<R>) {
        let (receipt, stop, late, kept) = {
            let mut state = self.control.lock();
            let (receipt, late) = state.record_for(self.actor_id(), failure);
            let kept = match &late {
                None => Ok(in_report()),
                Some(_) => Err(in_report),
            };
            if let Some(cause) = cause {
                cause.get_or_init(|| receipt.clone());
            }
            let id = receipt.0;
            if startup {
                self.mark_startup(id);
            }
            let cause = if startup {
                StopCause::StartupFailure(id)
            } else {
                StopCause::Failure(id)
            };
            let stop = self.begin_stop(&mut state, cause);
            (receipt, stop, late, kept)
        };

        before_stop(receipt.0);
        if let Some(failure) = late {
            self.report_late(&failure);
        }
        if let Some((deadline, action)) = stop {
            self.finish_stop(deadline, action, true);
        }

        // A late failure's closure still owns its error, a destructor that calls back into this
        // group can't run under the lock, and the failure already reached the late diagnostic.
        match kept {
            Ok(kept) => (receipt, Some(kept)),
            Err(rejected) => {
                drop(rejected);
                (receipt, None)
            }
        }
    }

    /// A failure after the report went out. An aborting close kills the process right after
    /// `on_close`, the late writer is a thread the kill would beat, so it prints right here.
    fn report_late(&self, failure: &crate::AktorFailure) {
        #[cfg(not(target_family = "wasm"))]
        if self.control.lock().aborting {
            crate::report::report_before_kill(failure);
            return;
        }

        crate::report::report_after_callback(failure);
    }

    pub(crate) fn deadline(&self) -> Instant {
        self.control.lock().deadline.unwrap_or_else(Instant::now)
    }

    /// The deadline set when the stop began, before anything shortened it. The page keeps no
    /// separate one, its deadline only gets shorter once nothing is left running.
    pub(crate) fn hard_deadline(&self) -> Instant {
        let state = self.control.lock();
        #[cfg(not(target_family = "wasm"))]
        let deadline = state.hard_deadline.or(state.deadline);
        #[cfg(target_family = "wasm")]
        let deadline = state.deadline;

        deadline.unwrap_or_else(Instant::now)
    }

    /// A runner's whole close, each member with its own grace, plus its `on_close` window. Called
    /// under the app's lock, which `attach_runner` also takes before a runner's.
    fn runner_budget(&self) -> Duration {
        let members = self.control.lock().registered;
        let grace = self.control.grace;

        crate::report::shutdown_budget(grace, u32::try_from(members).unwrap_or(u32::MAX))
            .saturating_add(crate::report::callback_budget(grace))
    }

    /// Where `on_close` has to be done when the close ran past its deadline, counted from the hard
    /// deadline. An aborting group's watchdog kills here, a runner's parent waits until here.
    pub(crate) fn callback_window_end(&self) -> Instant {
        shutdown_deadline(
            self.hard_deadline(),
            crate::report::callback_budget(self.control.grace),
        )
    }

    /// Every actor is done, what's left only gets one more grace.
    pub(crate) fn shorten_deadline(&self) -> Instant {
        let shorter = shutdown_deadline(Instant::now(), self.control.grace);
        let deadline = {
            let mut state = self.control.lock();
            let deadline = state
                .deadline
                .map_or(shorter, |current| current.min(shorter));

            state.deadline = Some(deadline);
            deadline
        };

        #[cfg(not(target_family = "wasm"))]
        super::native::poke();

        deadline
    }

    pub(crate) async fn bounded<F: Future>(
        &self,
        deadline: Instant,
        future: F,
    ) -> Option<F::Output> {
        let mut changes = self.control.changed.subscribe();
        let mut work = core::pin::pin!(future);

        loop {
            let until = changes
                .borrow_and_update()
                .map_or(deadline, |limit| limit.min(deadline));
            let wait = async {
                tokio::select! {
                    biased;
                    output = &mut work => Some(output),
                    _ = changes.changed() => None,
                }
            };

            let next = bounded(until, wait).await;
            match next {
                Some(Some(output)) => return Some(output),
                Some(None) => continue,
                None => return None,
            }
        }
    }
}

impl Drop for Driver {
    fn drop(&mut self) {
        let group = &self.0;
        if !group.control.lock().listening || group.control.completed.borrow().is_some() {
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
            // A dropped driver cannot wait for a receipt on its caller's thread.
            let action = {
                let mut state = kill.control.lock();
                state.listening = false;
                state.stop_unstarted()
            };
            kill.finish_stop(kill.deadline(), action, false);
        }
    }
}

impl Drop for Control {
    fn drop(&mut self) {
        self.publish(true);
    }
}

impl Control {
    fn publish(&self, driver_lost: bool) {
        if self.completed.borrow().is_some() {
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
            .and_then(|parent| Some((parent.group.upgrade()?, parent.registration)));
        if let Some((group, registration)) = parent {
            let mut state = group.lock();
            if state.deadline.is_none() {
                state.runners.0.remove(&registration);
            }
        }

        self.completed.send_replace(Some(report));
    }

    pub fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        #[cfg(all(
            feature = "wasm_threads",
            target_family = "wasm",
            target_feature = "atomics"
        ))]
        return self.state.guard();

        #[cfg(not(all(
            feature = "wasm_threads",
            target_family = "wasm",
            target_feature = "atomics"
        )))]
        self.state.lock().unwrap_or_else(|error| error.into_inner())
    }
}

pub async fn stopped(stopping: &mut watch::Receiver<Option<Instant>>) {
    loop {
        if stopping.borrow_and_update().is_some() {
            return;
        }

        if stopping.changed().await.is_err() {
            return;
        }
    }
}

pub fn shutdown_deadline(now: Instant, grace: Duration) -> Instant {
    if let Some(deadline) = now.checked_add(grace) {
        return deadline;
    }

    let mut deadline = now;
    let mut low = 0;
    let mut high = grace.as_nanos();

    while low < high {
        let nanos = low + (high - low).div_ceil(2);
        let duration = Duration::new(
            (nanos / 1_000_000_000) as u64,
            (nanos % 1_000_000_000) as u32,
        );

        if let Some(candidate) = now.checked_add(duration) {
            deadline = candidate;
            low = nanos;
        } else {
            high = nanos - 1;
        }
    }

    deadline
}

#[cfg(all(test, not(target_family = "wasm")))]
mod tests {
    use super::*;
    #[tokio::test]
    async fn dropped_driver_publishes() -> ErTest {
        let group = AktorGroup::with_grace(Duration::from_secs(5));
        let completion = group.killswitch().wait_until_closed();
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
        assert!(stopped.failed());
        assert_eq!(
            stopped
                .to_string()
                .matches(crate::report::LOST_REPORT)
                .count(),
            1
        );
        assert_eq!(callback.await?, stopped.to_string());
        assert_eq!(stopped.to_string(), completion.await.to_string());
        Ok(())
    }

    #[cfg(feature = "tokio")]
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
            assert!(!stderr.contains("ShutdownDeadlineReached"), "{stderr}");

            return Ok(());
        }

        let group = AktorGroup::new_group(Duration::from_secs(2), AktorProcess::End);
        group.on_shutdown(|report| println!("{report}")).er_test()?;
        let (driver, launching) = group.listen().er_test()?;
        drop(launching);
        drop(driver);

        group.killswitch().wait_until_closed().await;
        panic!("the dropped driver published instead of exiting");
    }

    #[cfg(feature = "tokio")]
    #[tokio::test]
    async fn thread_failure() -> ErTest {
        type StartGroup = fn(&mut AktorGroup) -> ErResult<(), AktorGroupError>;

        let starters: &[StartGroup] = &[
            AktorGroup::start,
            #[cfg(feature = "std_thread")]
            AktorGroup::start_standard,
        ];

        for start in starters {
            let mut group = AktorGroup::with_grace(Duration::from_secs(5));
            let completed = group.killswitch().wait_until_closed();

            crate::executor::FAIL_SPAWN.with(|setting| setting.set(Some("aktor group")));
            let result = start(&mut group);
            crate::executor::FAIL_SPAWN.with(|setting| setting.set(None));

            let Err(error) = result else {
                panic!("thread failure didn't fail the start");
            };

            let (AktorGroupError::StartFailed { report }, printed) = error.top.into() else {
                panic!("group start lost its shutdown report");
            };
            assert!(report.failures[0].report().contains("injected"));
            assert!(printed.contains("injected"));
            assert!(completed.await.failed());
        }

        Ok(())
    }

    #[test]
    fn large_grace() -> ErTest {
        let now = Instant::now();

        for grace in [
            Duration::ZERO,
            Duration::from_nanos(1),
            Duration::from_secs(5),
        ] {
            assert_eq!(
                shutdown_deadline(now, grace),
                now.checked_add(grace).unwrap()
            );
        }

        let last = shutdown_deadline(now, Duration::MAX);

        assert_eq!(shutdown_deadline(now, last.duration_since(now)), last);
        assert!(last.checked_add(Duration::from_nanos(1)).is_none());

        let group = AktorGroup::with_grace(Duration::MAX);

        group.killswitch().stop_with(StopCause::Requested);
        assert!(group.killswitch().deadline() > Instant::now() + Duration::from_secs(5));

        Ok(())
    }
}

#[cfg(aktor_shared_group)]
impl crate::start_context::AktorStartContext<AktorGroup> {
    pub fn wait_prerequisites(&mut self) -> impl Future<Output = ()> + Send + 'static + use<> {
        let ids = core::mem::take(&mut self.prerequisites);
        let control = (!ids.is_empty()).then(|| self.group.control.clone());
        async move {
            let Some(control) = control else { return };

            let mut changed = control.application_changed.subscribe();
            loop {
                {
                    let state = control.lock();
                    if state.deadline.is_none() && state.report.ready(&ids) {
                        return;
                    }
                }

                if changed.changed().await.is_err() {
                    core::future::pending::<()>().await;
                }
            }
        }
    }
}
