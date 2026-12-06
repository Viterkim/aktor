use super::driver::poll_owners;
use super::*;
use crate::AktorExecution;
use crate::setup::{
    AktorBranch, LaunchError, StartFailure,
    group::{AktorSetupGroup, both, observed},
};
#[cfg(any(test, feature = "embassy_cross_core"))]
use crate::types::group::RegisterOwnerErr;
use crate::types::group::{ClaimListenerErr, RegisterShutdownErr, RegistrationErr};

#[cfg(feature = "std")]
use crate::panic::panic_tree;
use crate::{AktorGroupError, OwnerExit};

impl<Clock: AktorGroupClock> Control<Clock> {
    pub fn freeze(&self) -> &AktorShutdownReport {
        self.frozen.get_or_init(|| self.report.borrow().snapshot())
    }

    pub(super) fn publish(&self) -> &AktorShutdownReport {
        let report = self.freeze();

        // Someone waiting for the close may exit right away, the late lines go out first.
        #[cfg(all(feature = "std", not(target_family = "wasm")))]
        crate::report::flush_late(crate::report::reserve(self.grace));

        self.published.set(true);
        self.wake();
        report
    }

    /// Wakes whoever waits on the group. A waker that panics there is the group's own failure.
    pub fn wake(&self) {
        #[cfg(feature = "std")]
        self.changed.notify(|payload| {
            let failure = er_new!(crate::AktorFailureSource::GroupDriver, panic_tree(payload));

            self.record_failure(self.root, AktorFailureInput::from_tree(failure));
        });
        #[cfg(not(feature = "std"))]
        self.changed.notify();
    }

    pub fn record_failure(
        &self,
        actor: crate::ActorId,
        input: AktorFailureInput,
    ) -> crate::Delivery {
        if self.frozen.get().is_some() {
            let failure = self.report.borrow().failure_record(actor, input);
            #[cfg(feature = "std")]
            crate::report::report_after_callback(&failure);

            return failure.delivery;
        }

        self.report.borrow_mut().record_for(actor, input)
    }
}

impl<Clock: AktorGroupClock> AktorGroup<Clock> {
    fn register_attempt(&self, name: &str, kind: crate::AktorExecution) -> crate::ActorId {
        let id = self.startup_failure.member.0;
        self.control
            .owners_count
            .set(self.control.owners_count.get().saturating_add(1));
        self.control
            .report
            .borrow_mut()
            .attempt(id, name, kind, crate::InitState::Unknown)
            .owner = Some(crate::AktorOwnerOutcome {
            retirement: OwnerExit::StillRunning,
            ran_past_grace: false,
        });
        id
    }

    #[cfg(any(test, feature = "embassy_cross_core"))]
    pub(crate) fn register_observed_owner(
        &mut self,
        name: String,
        kind: crate::AktorExecution,
        shutdown: Box<dyn Fn()>,
        cancel: Option<Box<dyn Fn()>>,
        status: Box<dyn Fn() -> OwnerStatus>,
        owner: LocalFuture<'static, Option<AktorFailureInput>>,
    ) -> ErResult<(), AktorGroupError> {
        self.check_registration()
            .inspect_err(|_| self.killswitch().validate_attempt(&name, kind))
            .er_with(|reason| (&name, kind, *reason))
            .er_with(|error: &RegisterOwnerErr| error.reason.public())?;

        let id = self.register_attempt(&name, kind);
        self.owners.borrow_mut().push(Entry {
            id,
            name,
            kind,
            shutdown,
            cancel,
            status,
            owner,
            finished: false,
        });

        self.control.wake();
        Ok(())
    }

    /// Unrepresentable deadlines clamp to the clock's last supported instant.
    pub(crate) fn with_grace(
        grace: Duration,
        #[cfg(aktor_host_producer)] producer: core::num::NonZeroU128,
    ) -> Self {
        let report = crate::Recorder::new(
            #[cfg(aktor_host_producer)]
            producer,
        );
        let root = report.root;
        Self {
            stop_on_drop: true,
            spawner: None,
            rejected: None,
            startup_failure: crate::start_context::Registration::new(root),
            control: Rc::new(Control {
                root,
                stopping: Cell::new(false),
                observer: Cell::new(Observer::Shutdown),
                listening: Cell::new(false),
                driver_loss: Cell::new(None),
                final_hook: RefCell::new(None),
                shutdown_hook: RefCell::new(None),
                polling_final: Cell::new(false),
                grace,
                deadline: Cell::new(None),
                owner_deadline: Cell::new(None),
                owners_count: Cell::new(0),
                frozen: Default::default(),
                published: Cell::new(false),
                changed: Event::default(),
                report: RefCell::new(report),
            }),
            owners: Rc::new(RefCell::new(Vec::new())),
        }
    }

    #[cfg(aktor_host_producer)]
    pub(crate) fn producer(&self) -> core::num::NonZeroU128 {
        self.control.report.borrow().producer
    }

    pub(crate) fn track_member(&mut self) -> crate::ActorId {
        let id = crate::ActorId::next();
        self.startup_failure.push(id);
        id
    }

    pub(crate) fn new_registration(&self) -> Self {
        Self {
            stop_on_drop: false,
            spawner: None,
            rejected: self.rejected.clone(),
            control: self.control.clone(),
            startup_failure: self.startup_failure.clone(),
            owners: self.owners.clone(),
        }
    }

    pub(crate) fn check_started(&self) -> ErResult<(), AktorGroupError> {
        self.check_registration().er_with(RegistrationErr::public)
    }

    fn check_registration(&self) -> ErResult<(), RegistrationErr> {
        if self.control.published.get() {
            er_bail!(RegistrationErr::Stopped);
        }
        if self.control.stopping.get() {
            er_bail!(RegistrationErr::Stopping);
        }
        if !self.control.listening.get() {
            er_bail!(RegistrationErr::NotStarted);
        }

        Ok(())
    }

    pub(crate) fn killswitch(&self) -> AktorKillSwitch<Clock> {
        AktorKillSwitch {
            control: self.control.clone(),
            startup_failure: self.startup_failure.clone(),
        }
    }

    pub fn wait_until_closed(&self) -> LocalFuture<'static, AktorShutdownReport> {
        self.wait_report(WaitFor::Shutdown)
    }

    fn wait_report(&self, until: WaitFor) -> LocalFuture<'static, AktorShutdownReport> {
        let control = self.control.clone();
        let rejected = self.rejected.clone();

        Box::pin(async move {
            let changed = control.changed.listen();
            poll_fn(|cx| {
                changed.register(cx);
                if let Some(rejected) = &rejected {
                    let driver = rejected.borrow_mut().take();
                    if let Some(mut driver) = driver
                        && driver.as_mut().poll(cx).is_pending()
                    {
                        *rejected.borrow_mut() = Some(driver);
                    }
                }

                if (control.driver_loss.get().is_some() || !control.listening.get())
                    && !control.published.get()
                    && control.stopping.get()
                    && super::driver::poll_final_hook(&control, cx).is_ready()
                {
                    control.publish();
                }

                match until {
                    WaitFor::Rollback if control.observer.get() == Observer::RolledBack => {
                        Poll::Ready(control.report.borrow().snapshot())
                    }
                    WaitFor::Rollback | WaitFor::Shutdown => {
                        if control.published.get() {
                            Poll::Ready(control.freeze().clone())
                        } else {
                            Poll::Pending
                        }
                    }
                }
            })
            .await
        })
    }

    pub(crate) fn on_shutdown<Hook, Output, Mode>(
        &self,
        hook: Hook,
    ) -> ErResult<(), AktorGroupError>
    where
        Hook: FnOnce(AktorShutdownReport) -> Output + 'static,
        Output: crate::AktorShutdownOutput<Mode>,
        Output::Future: 'static,
    {
        let error = if self.control.published.get() {
            Some(RegisterShutdownErr::Stopped)
        } else if self.killswitch().is_stopping() {
            Some(RegisterShutdownErr::Stopping)
        } else if self.control.shutdown_hook.borrow().is_some() {
            Some(RegisterShutdownErr::AlreadyRegistered)
        } else {
            None
        };

        if let Some(error) = error {
            let dropped = self.drop_refused(hook, crate::AktorFailureSource::ShutdownCallback);
            return Err(er_new!(error)
                .er_add(dropped)
                .er_with(RegisterShutdownErr::public));
        }

        *self.control.shutdown_hook.borrow_mut() = Some(Box::new(move |report| {
            Box::pin(async move { hook(report).into_shutdown().await })
        }));
        Ok(())
    }

    fn drop_refused(
        &self,
        value: impl Sized,
        source: crate::AktorFailureSource<()>,
    ) -> Vec<ErTree<crate::AktorFailureSource<()>>> {
        let mut errors = Vec::new();
        super::driver::contain(
            || drop(value),
            |error| {
                errors.push(source.clone().er_save("drop", error.er_snapshot()));
                let failure = AktorFailureInput::from_tree(er_new!(source.clone(), error));
                self.killswitch().fail(failure);
            },
        );
        errors
    }

    pub(crate) fn spawn_driver(
        &mut self,
        spawn: crate::setup::kind::LocalSpawner,
    ) -> ErResult<(), crate::AktorStartReason> {
        use crate::AktorStartReason;

        let driver = self.listen().er_with(|err| err.start_reason())?;
        let retained = Rc::new(RefCell::new(Some(driver)));
        let submitted = retained.clone();

        let result = spawn(Box::pin(poll_fn(move |cx| {
            let driver = submitted.borrow_mut().take();
            let Some(mut driver) = driver else {
                return Poll::Ready(());
            };

            if driver.as_mut().poll(cx).is_ready() {
                Poll::Ready(())
            } else {
                *submitted.borrow_mut() = Some(driver);
                Poll::Pending
            }
        })));

        if let Err(report) = result {
            self.rejected = Some(retained);
            let error = er_new!(AktorStartReason::SpawnFailed, report);
            let source =
                crate::AktorFailureSource::GroupDriver.er_save("startup", error.er_snapshot());
            self.killswitch()
                .fail_startup(AktorFailureInput::from_tree(source));
            return Err(error);
        }

        // Keep the executor alive while the app is holding it.
        self.spawner = Some(spawn);
        Ok(())
    }

    /// A handle whose actor never launched, calls on it find it closed.
    pub(crate) fn closed_handle<S: 'static>(&self, name: &str) -> Handle<S, (), Clock> {
        let (handle, owner) = closed_channel::<S, Clock>(
            #[cfg(aktor_host_producer)]
            self.producer(),
        );

        owner
            .inner
            .set_group(name, crate::AktorExecution::Local, self.killswitch().into());
        drop(owner);
        handle.with_membership(self.startup_failure.member.0)
    }

    pub(crate) fn spawn_with_custom<
        S: 'static,
        E: 'static,
        Kind: crate::setup::kind::AktorMode,
        Runner,
        RunnerOutput,
        RunnerError,
        SetupOutput,
        CleanupOutput,
    >(
        &mut self,
        name: String,
        capacity: usize,
        start: impl AsyncFnOnce() -> SetupOutput + 'static,
        end: impl AsyncFnOnce(S) -> CleanupOutput + 'static,
        hooks: hooks::CallHooks<S>,
        runner: Runner,
    ) -> Result<Handle<S, (), Clock>, AktorStateError>
    where
        SetupOutput: crate::local::impls::runner::LocalSetupOutput<S, E>,
        CleanupOutput: crate::local::impls::runner::LocalCleanupOutput<E>,
        Runner: for<'a> AsyncFnOnce(AktorInbox<'a, S>) -> RunnerOutput + 'static,
        RunnerOutput: crate::AktorJobOutput<RunnerError, Value = ()>,
    {
        let kind = Kind::EXECUTION;
        if self.killswitch().is_stopping() {
            self.killswitch().validate_attempt(&name, kind);
            return Err(AktorStateError::Closed);
        }

        if !self.control.listening.get() {
            self.killswitch().validate_attempt(&name, kind);
            return Err(AktorStateError::NotStarted);
        }

        let (handle, mut owner) = crate::local::channel::<S, Clock>(
            capacity,
            #[cfg(aktor_host_producer)]
            self.producer(),
        )?;

        owner.hooks = hooks;
        #[cfg(aktor_browser_local)]
        {
            owner.page = Clock::EXECUTION == crate::AktorExecution::BrowserLocal;
        }
        owner
            .inner
            .set_group(name.as_str(), kind, self.killswitch().into());

        let shutdown = handle.clone();
        let cancel = handle.clone();

        let id = self.register_attempt(&name, kind);
        let completion = owner.inner.jobs.completion.clone();
        self.owners.borrow_mut().push(Entry {
            id,
            status: Box::new(move || OwnerStatus {
                cleanup: completion.cleanup_completed.get().into(),
                ran_past_grace: completion.cut_call.get() || completion.ran_out.get(),
                init: completion.init.get(),
            }),
            name,
            kind,
            shutdown: Box::new(move || {
                shutdown.shutdown();
            }),
            cancel: Some(Box::new(move || {
                cancel.cancel_calls();
            })),
            owner: Box::pin(async move {
                owner
                    .run_prepared(
                        async move || start().await,
                        async move |state| end(state).await,
                        runner,
                    )
                    .await;
                None
            }),
            finished: false,
        });

        self.control.wake();
        Ok(handle.with_membership(id))
    }

    /// Move this future onto your local executor to drive the actors.
    /// Dropping it cancels the actors and publishes a failed report.
    pub(crate) fn listen(
        &mut self,
    ) -> ErResult<LocalFuture<'static, AktorShutdownReport>, AktorGroupError> {
        self.claim().er_with(ClaimListenerErr::public)?;
        self.stop_on_drop = true;

        let driver = Driver {
            control: self.control.clone(),
            owners: self.owners.clone(),
        };
        let group = Self {
            stop_on_drop: false,
            spawner: None,
            rejected: self.rejected.clone(),
            control: self.control.clone(),
            startup_failure: self.startup_failure.clone(),
            owners: self.owners.clone(),
        };

        Ok(Box::pin(async move {
            let changed = group.control.changed.listen();
            poll_fn(|cx| {
                changed.register(cx);
                poll_owners(&group.owners, cx, &group.control);

                if group.killswitch().is_stopping() {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            })
            .await;

            drop(changed);

            let report = shutdown::finish(group).await;

            drop(driver);
            report
        }))
    }

    fn claim(&self) -> ErResult<(), ClaimListenerErr> {
        if self.control.stopping.get() {
            er_bail!(ClaimListenerErr::Stopped);
        }

        if self.control.listening.replace(true) {
            er_bail!(ClaimListenerErr::AlreadyListening)
        } else {
            Ok(())
        }
    }
}
impl<Clock: AktorGroupClock> Drop for AktorGroup<Clock> {
    fn drop(&mut self) {
        if self.stop_on_drop {
            self.killswitch().stop_with(StopCause::Requested);
        }
    }
}

impl<Clock: AktorGroupClock> crate::start_context::StartScope for AktorGroup<Clock> {
    fn begin_start(&self, _: crate::start_context::GroupCreation) {
        self.control.observer.set(Observer::Startup);
    }

    fn commit_start(&mut self) -> bool {
        if self.check_registration().is_err() || self.killswitch().has_startup_failure() {
            return false;
        }
        self.control.observer.set(Observer::Shutdown);
        self.stop_on_drop = false;
        true
    }

    fn accept_failure(&self, report: AktorShutdownReport) -> AktorShutdownReport {
        let hook = self.control.shutdown_hook.borrow_mut().take();
        let mut report = report;
        driver::contain(
            || drop(hook),
            |error| {
                self.killswitch().fail(AktorFailureInput::from_tree(er_new!(
                    crate::AktorFailureSource::ShutdownCallback,
                    error
                )));
                report = self.control.report.borrow().snapshot();
            },
        );
        self.abandon_start(crate::start_context::GroupCreation);
        if self.rejected.is_some() {
            // This receipt drove rollback after the executor refused the driver.
            self.control.publish();
        }
        report
    }

    fn abandon_start(&self, _: crate::start_context::GroupCreation) {
        self.control.observer.set(Observer::Shutdown);
        self.control.wake();
        if self.control.stopping.get()
            && (self.control.driver_loss.get().is_some() || !self.control.listening.get())
            && !self.control.published.get()
        {
            driver::finish_without_driver(&self.control);
        }
    }
}

impl<Clock: AktorGroupClock> AktorKillSwitch<Clock> {
    pub(crate) fn actor_id(&self) -> crate::ActorId {
        self.startup_failure.member.0
    }

    pub(crate) fn validate_attempt(&self, name: &str, kind: crate::AktorExecution) {
        {
            let id = self.actor_id();
            self.control.report.borrow_mut().attempt(
                id,
                name,
                kind,
                crate::InitState::NeverEntered,
            );
        }
    }

    pub(crate) fn init_evidence(&self, init: crate::InitState) {
        if let Some(attempt) = self.control.report.borrow_mut().actor_mut(self.actor_id()) {
            attempt.init = attempt.init.observed(init);
        }
        if init == crate::InitState::Ready {
            self.control.wake();
        }
    }

    pub(crate) fn stop_with(&self, cause: StopCause) {
        if !self.control.stopping.replace(true) {
            self.control.report.borrow_mut().stop_cause = Some(cause);
            let grace = self.control.grace;
            let budget = crate::report::shutdown_budget(grace, self.control.owners_count.get());
            let callback = budget.saturating_add(crate::report::callback_budget(grace));

            self.control.deadline.set(Some(Deadlines {
                close: Clock::deadline(budget),
                callback: Clock::deadline(callback),
            }));

            if !self.control.listening.get() {
                super::driver::finish_without_driver(&self.control);
            }
        }

        self.control.wake();
    }

    pub(crate) fn is_stopping(&self) -> bool {
        self.control.stopping.get()
    }

    pub(crate) async fn cleanup_turn(&self) -> Option<LocalFuture<'static, ()>> {
        let changed = self.control.changed.listen();
        poll_fn(|cx| {
            changed.register(cx);
            if self.control.published.get() || self.control.driver_loss.get().is_some() {
                return Poll::Ready(None);
            }

            match self.control.owner_deadline.get() {
                Some((id, until)) if id == self.actor_id() => Poll::Ready(Some(Clock::wait(until))),
                _ => Poll::Pending,
            }
        })
        .await
    }

    /// Use the time left on the actor’s shutdown deadline.
    #[cfg(feature = "embassy_cross_core")]
    pub(crate) async fn end_within<F: Future>(&self, end: F) -> Option<F::Output> {
        crate::local::signal::within(end, self.cleanup_turn().await?).await
    }

    pub(crate) async fn wait_stopping(&self) {
        let changed = self.control.changed.listen();
        poll_fn(|cx| {
            changed.register(cx);

            if self.is_stopping() {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
        .await
    }

    /// Stopped or failed while a `start` was still running.
    pub(crate) fn is_startup_aborted(&self) -> bool {
        self.is_stopping()
    }

    pub(crate) fn has_startup_failure(&self) -> bool {
        self.startup_id().is_some_and(|id| {
            let report = self.control.report.borrow();
            report.stop_cause == Some(StopCause::StartupFailure(id))
        })
    }

    #[cfg(aktor_cross_core)]
    pub(crate) fn delivery(&self, id: FailureId) -> Option<crate::Delivery> {
        self.control
            .report
            .borrow()
            .failure(id)
            .map(|failure| failure.delivery.clone())
    }

    pub(crate) fn driver_failure(&self) -> Option<FailureId> {
        self.control.driver_loss.get()
    }

    pub(crate) fn driver_loss<E: 'static>(&self) -> Option<crate::setup::StartFailure<E>> {
        let id = self.control.driver_loss.get()?;
        let report = self.control.report.borrow();
        let failure = report.failure(id)?;
        let mut error = crate::LaunchError::new(crate::AktorStartReason::Stopping);
        error.failure_id = Some(id);
        Some(error.er_save("startup", failure.delivery.failure().snapshot()))
    }

    pub(crate) fn startup_id(&self) -> Option<FailureId> {
        self.startup_failure
            .member
            .1
            .get()
            .or(self.control.driver_loss.get())
    }

    pub(crate) fn fail_startup(&self, reason: AktorFailureInput) -> FailureId {
        self.record_failure(reason, true).0
    }

    pub(crate) fn fail(&self, reason: AktorFailureInput) -> FailureId {
        self.record_failure(reason, false).0
    }

    pub(crate) fn startup_error(
        &self,
        actor: String,
        kind: crate::AktorExecution,
        message: ErSnapshot,
    ) -> FailureId {
        self.fail_startup(AktorFailureInput::actor(
            actor,
            kind,
            crate::AktorPhase::Start,
            message,
        ))
    }

    pub(super) fn owner_failure(&self, actor: crate::ActorId, failure: AktorFailureInput) {
        let id = self.control.record_failure(actor, failure).0;
        self.stop_with(StopCause::Failure(id));
    }

    pub(crate) fn record_failure(
        &self,
        failure: AktorFailureInput,
        startup: bool,
    ) -> crate::Delivery {
        let receipt = self.control.record_failure(self.actor_id(), failure);
        let id = receipt.0;
        if startup && self.control.driver_loss.get().is_none() {
            for receipt in self.startup_failure.receipts() {
                if receipt.get().is_none() {
                    receipt.set(Some(id));
                }
            }
        }

        self.stop_with(if startup {
            StopCause::StartupFailure(id)
        } else {
            StopCause::Failure(id)
        });
        receipt
    }
}

impl<Clock: AktorGroupClock> Clone for AktorKillSwitch<Clock> {
    fn clone(&self) -> Self {
        Self {
            control: self.control.clone(),
            startup_failure: self.startup_failure.clone(),
        }
    }
}

enum WaitFor {
    Shutdown,
    Rollback,
}

impl<Clock: crate::local::clock::AktorGroupClock> AktorSetupGroup
    for crate::local::AktorGroup<Clock>
{
    type AktorKillSwitch = crate::local::AktorKillSwitch<Clock>;
    type Completion = LocalFuture<'static, AktorShutdownReport>;

    type Ready<E: 'static> = LocalFuture<'static, Result<(), StartFailure<E>>>;

    type Grace = Duration;

    fn create(
        _: crate::start_context::GroupCreation,
        #[cfg(aktor_host_producer)] producer: core::num::NonZeroU128,
        grace: Self::Grace,
    ) -> Self {
        Self::with_grace(
            grace,
            #[cfg(aktor_host_producer)]
            producer,
        )
    }

    fn registration(&self) -> Self {
        self.new_registration()
    }

    fn clone_app(&self) -> Self {
        let mut group = self.new_registration();
        group.spawner = self.spawner.clone();
        group
    }

    fn track_member(&mut self) {
        self.track_member();
    }

    fn observe_ready<E: 'static>(
        ready: Self::Ready<E>,
        kill: Self::AktorKillSwitch,
        name: String,
    ) -> Self::Ready<E> {
        Box::pin(observed::<Self, E>(ready, kill, name))
    }

    fn failed_ready<E: 'static>(failure: StartFailure) -> Self::Ready<E> {
        Box::pin(async move {
            Err(LaunchError::project(failure, |init| {
                init.map(|never| match never {})
            }))
        })
    }

    fn validate_attempt(&self, name: &str, kind: AktorExecution) {
        self.killswitch().validate_attempt(name, kind);
    }

    fn startup_id(kill: &Self::AktorKillSwitch) -> Option<crate::FailureId> {
        kill.startup_id()
    }

    fn source_is_failure(kill: &Self::AktorKillSwitch) -> bool {
        kill.has_startup_failure()
    }

    fn check_started(&self) -> ErResult<(), AktorGroupError> {
        self.check_started()
    }

    fn killswitch(&self, _: crate::start_context::GroupCreation) -> Self::AktorKillSwitch {
        self.killswitch()
    }

    fn wait_until_closed(&self) -> Self::Completion {
        self.wait_until_closed()
    }

    fn wait_rollback(&self) -> Self::Completion {
        self.wait_report(WaitFor::Rollback)
    }

    fn stop(kill: &Self::AktorKillSwitch) {
        kill.stop_with(crate::StopCause::Requested);
    }

    fn fail_startup(
        kill: &Self::AktorKillSwitch,
        failure: crate::AktorFailureInput,
    ) -> crate::FailureId {
        kill.fail_startup(failure)
    }

    fn startup_aborted(kill: &Self::AktorKillSwitch) -> bool {
        kill.is_startup_aborted()
    }

    fn pair<A: 'static, B: 'static>(
        first: Self::Ready<A>,
        second: Self::Ready<B>,
        first_kill: Self::AktorKillSwitch,
        second_kill: Self::AktorKillSwitch,
    ) -> Self::Ready<AktorBranch<A, B>> {
        Box::pin(both(
            first,
            second,
            move || Self::source_is_failure(&first_kill),
            move || Self::source_is_failure(&second_kill),
        ))
    }

    fn map_ready<A: 'static, B: 'static>(
        ready: Self::Ready<A>,
        map: impl FnOnce(A) -> B + Send + 'static,
    ) -> Self::Ready<B> {
        Box::pin(async move {
            match ready.await {
                Ok(()) => Ok(()),
                Err(error) => Err(LaunchError::project(error, |init| init.map(map))),
            }
        })
    }
}

impl<Clock: AktorGroupClock> crate::start_context::AktorStartContext<AktorGroup<Clock>> {
    pub fn wait_prerequisites(&mut self) -> impl Future<Output = ()> + 'static + use<Clock> {
        let ids = core::mem::take(&mut self.prerequisites);
        let control = (!ids.is_empty()).then(|| self.group.control.clone());
        async move {
            let Some(control) = control else { return };

            let changed = control.changed.listen();
            core::future::poll_fn(|cx| {
                changed.register(cx);
                if !control.stopping.get() && control.report.borrow().ready(&ids) {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            })
            .await
        }
    }
}
