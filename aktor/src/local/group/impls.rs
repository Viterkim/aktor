use super::*;
use crate::setup::{StartFailure, group::AktorSetupGroup, kind::LocalSpawner, ready, run_cleanup};
use crate::start_context::StartPoll;
use crate::types::group::{ClaimListenerErr, RegisterShutdownErr};
use crate::{AktorExecution, AktorStartReason, below};

#[cfg(feature = "std")]
use crate::panic::{dispose_with, panics_in};
use crate::{AktorClosed, AktorGroupError};

impl<Clock: AktorGroupClock> Control<Clock> {
    pub fn expired(&self) -> bool {
        self.deadline
            .get()
            .is_some_and(|at| Clock::deadline(Duration::ZERO) >= at)
    }

    pub fn freeze(&self) -> &CloseRecord {
        self.frozen.get_or_init(|| {
            let mut report = self.report.borrow().snapshot();
            if let Some(task) = self.ended_task.take() {
                report.ended = Some(task);
            }
            report
        })
    }

    pub(super) fn publish(&self) -> &CloseRecord {
        let report = self.freeze();

        self.published.set(true);
        self.wake();
        report
    }

    pub fn wake(&self) {
        self.changed.notify(|payload| self.caught(payload));
    }

    #[cold]
    fn caught(&self, payload: crate::waker::Payload) {
        #[cfg(feature = "std")]
        {
            let record = |payload: &_| {
                let failure = er_new!(crate::AktorFailureSource::GroupDriver, panics_in(payload));
                self.record_failure(self.root, AktorFailureInput::from_tree(failure));
            };

            record(&payload);
            dispose_with(payload, record);
        }
        #[cfg(not(feature = "std"))]
        let () = payload;
    }

    pub fn record_failure(
        &self,
        actor: crate::ActorId,
        input: AktorFailureInput,
    ) -> crate::Delivery {
        let closed = self.frozen.get().is_some();
        let (delivery, late) = self.report.borrow_mut().record_for(actor, input, closed);

        if let Some(late) = late {
            crate::report::call_on_failure(self.on_failure, late.notification());
        }
        delivery
    }
}

impl<Clock: AktorGroupClock> AktorGroup<Clock> {
    #[track_caller]
    pub(crate) fn with_grace(
        grace: crate::AktorLimit,
        on_failure: fn((crate::AktorFailure, String)),
        producer: core::num::NonZeroU128,
    ) -> Self {
        let report = crate::Recorder::new(producer);
        let root = report.root;
        Self {
            stop_on_drop: false,
            spawner: None,
            rejected: None,
            member: Member::new(root),
            control: Rc::new(Control {
                root,
                stopping: Cell::new(false),
                observer: Cell::new(Observer::Shutdown),
                ended_early: Cell::new(None),
                ended_task: RefCell::default(),
                listening: Cell::new(false),
                driver_loss: Cell::new(None),
                final_hook: RefCell::new(None),
                shutdown_hook: RefCell::new(None),
                polling_final: Cell::new(false),
                grace: grace.duration(),
                deadline: Cell::new(None),
                turn: Cell::new(None),
                frozen: Default::default(),
                published: Cell::new(false),
                on_failure,
                warned: Default::default(),
                changed: Event::default(),
                report: RefCell::new(report),
                tasks: Default::default(),
                job_owners: RefCell::default(),
            }),
            owners: Rc::new(RefCell::new(Vec::new())),
        }
    }

    #[track_caller]
    pub(crate) fn spawned_by(
        grace: crate::AktorLimit,
        on_failure: fn((crate::AktorFailure, String)),
        spawner: LocalSpawner,
        producer: core::num::NonZeroU128,
    ) -> Self {
        let mut group = Self::with_grace(grace, on_failure, producer);

        group.spawner = Some(spawner);
        group
    }

    pub(crate) fn producer(&self) -> core::num::NonZeroU128 {
        self.control.report.borrow().producer
    }

    #[cfg(feature = "embassy_cross_core")]
    pub fn on_failure(&self) -> fn((crate::AktorFailure, String)) {
        self.control.on_failure
    }

    pub(crate) fn killswitch(&self) -> AktorKillSwitch<Clock> {
        AktorKillSwitch {
            control: self.control.clone(),
            member: self.member,
        }
    }

    pub fn wait_until_closed(&self) -> LocalFuture<'static, CloseRecord> {
        self.wait_report(WaitFor::Shutdown)
    }

    fn wait_report(&self, until: WaitFor) -> LocalFuture<'static, CloseRecord> {
        let control = self.control.clone();
        let rejected = self.rejected.clone();

        Box::pin(async move {
            let _waiter = Waiter(&control);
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
        Hook: FnOnce(AktorClosed) -> Output + 'static,
        Output: crate::AktorCloseOutput<Mode>,
        Output::Future: 'static,
    {
        let error = if self.control.published.get() {
            Some(RegisterShutdownErr::Stopped)
        } else if self.control.stopping.get() {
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
            Box::pin(async move { run_cleanup(hook(report.into_closed()).into_shutdown()).await })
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
                errors.push(source.clone().er_add(error.clone()));
                let failure = AktorFailureInput::from_tree(er_new!(source.clone(), error));
                self.killswitch().fail(failure);
            },
        );
        errors
    }

    pub(crate) fn spawn_owner(
        &mut self,
        (name, kind): (String, crate::AktorExecution),
        mut owner: Owner,
        hooks: hooks::CallHooks<dyn Any>,
        steps: Steps,
    ) -> Result<(crate::ActorId, LocalReady), StartFailure> {
        owner.hooks = hooks;
        #[cfg(aktor_browser_local)]
        {
            owner.page = Clock::EXECUTION == crate::AktorExecution::BrowserLocal;
        }

        let owner = owner.running(steps);
        let kill = self.killswitch();
        if kill.is_stopping() {
            kill.record_unstarted(&name, kind);
            er_bail!(AktorStartReason::Stopping);
        }
        if !self.control.listening.get() {
            kill.record_unstarted(&name, kind);
            er_bail!(AktorStartReason::NotStarted);
        }

        let shared = owner.shared();
        shared.set_group(name.as_str(), kind, kill.clone().into());
        let id = kill.actor_id();
        self.control
            .report
            .borrow_mut()
            .register_attempt(id, &name, kind);

        let on_panic = kill.clone();
        let (sent, initialized) = ready::channel(move |payload| on_panic.caught(payload));
        let (starting, label) = (kill.clone(), name.clone());
        let started = Box::new(move |result| {
            ready::started(
                result,
                || starting.is_stopping(),
                |report| starting.startup_error(label, kind, report),
                |result| sent.send(result),
            )
        });

        let observed = owner.completion();
        self.control
            .job_owners
            .borrow_mut()
            .push(Rc::downgrade(&observed));
        self.owners.borrow_mut().push(Entry {
            id,
            name,
            kind,
            shared: Keep::new(shared),
            owner: Box::pin(owner.run(started)),
            finished: false,
        });
        self.control.wake();

        let started = Box::pin(async move {
            if let Some(result) = initialized.await {
                return result;
            }
            if let Some(failure) = kill.driver_loss() {
                return Err(failure);
            }

            Err(ready::lost(&observed).await)
        });
        Ok((id, started))
    }

    pub(crate) fn listen(
        &mut self,
    ) -> ErResult<LocalFuture<'static, CloseRecord>, AktorGroupError> {
        self.claim().er_with(ClaimListenerErr::public)?;
        self.stop_on_drop = true;

        let driver = Driver {
            kill: AktorKillSwitch {
                control: self.control.clone(),
                member: Member::new(self.control.root),
            },
            owners: self.owners.clone(),
        };
        Ok(Box::pin(shutdown::drive(driver)))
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
        if self.control.stopping.get() || !self.control.listening.get() {
            return false;
        }
        self.control.observer.set(Observer::Shutdown);
        self.stop_on_drop = false;

        if let Some(cause) = self.control.ended_early.take() {
            self.killswitch().stop_with(cause);
        }
        true
    }

    fn accept_failure(&self) -> impl Future<Output = CloseRecord> + 'static {
        let hook = self.control.shutdown_hook.borrow_mut().take();
        driver::contain(
            || drop(hook),
            |error| {
                self.killswitch().fail(AktorFailureInput::from_tree(er_new!(
                    crate::AktorFailureSource::ShutdownCallback,
                    error
                )));
            },
        );

        self.control.freeze();
        self.abandon_start(crate::start_context::GroupCreation);

        if self.rejected.is_some() {
            self.control.publish();
        }

        self.wait_until_closed()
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
    pub fn late_call(&self, name: &str, operation: AktorOperation) -> bool {
        let closed = self.control.published.get();
        if closed {
            self.late_input(name, operation);
        }
        closed
    }

    pub fn late_input(&self, name: &str, operation: AktorOperation) {
        if self.control.warned.borrow_mut().insert(operation.caller) {
            crate::report::late_call(self.control.on_failure, name, operation);
        }
    }

    pub fn report_failure(&self, failure: (crate::AktorFailure, String)) {
        crate::report::call_on_failure(self.control.on_failure, failure);
    }

    pub fn grace(&self) -> Option<Duration> {
        self.control.grace
    }

    pub(crate) fn running(&self) -> Vec<crate::AktorRunning> {
        let report = self.control.report.borrow();
        let turn = self.control.turn.get().filter(|turn| turn.ending);
        let mut running = report.running(|id| turn.is_some_and(|turn| turn.actor == id));

        self.control.tasks.running(&mut running);

        for owner in self
            .control
            .job_owners
            .borrow()
            .iter()
            .filter_map(Weak::upgrade)
        {
            if let Some((name, _, _)) = owner.group.borrow().as_ref() {
                running.extend(owner.jobs.running(name));
            }
        }

        if self.control.polling_final.get() || self.control.final_hook.borrow().is_some() {
            running.push(crate::AktorRunning {
                name: "on_close".into(),
                what: crate::AktorWhat::App,
                line: report.started_line(),
                at: crate::AktorAt::End,
                stopping: None,
                at_stop: None,
            });
        }

        running
    }

    pub(crate) fn actor_id(&self) -> crate::ActorId {
        self.member.id
    }

    pub(crate) fn record_unstarted(&self, name: &str, kind: AktorExecution) {
        self.control.report.borrow_mut().attempt(
            self.actor_id(),
            name,
            kind,
            crate::InitState::NeverEntered,
        );
    }

    pub(crate) fn init_evidence(&self, init: crate::InitState) {
        if let Some(attempt) = self.control.report.borrow_mut().actor_mut(self.actor_id()) {
            attempt.init = attempt.init.observed(init);
        }
    }

    pub(crate) fn stop_with(&self, cause: StopCause) {
        if !self.control.stopping.replace(true) {
            self.control
                .deadline
                .set(self.control.grace.map(Clock::deadline));
            self.control.report.borrow_mut().stop_cause = Some(cause);

            if !self.control.listening.get() {
                super::driver::finish_without_driver(&self.control);
            }
        }

        self.control.wake();
    }

    fn stop_after_start(&self, cause: StopCause) {
        if self.control.observer.get() == Observer::Startup {
            let early = self.control.ended_early.get();
            self.control.ended_early.set(early.or(Some(cause)));
            return;
        }

        self.stop_with(cause);
    }

    pub(crate) fn job_failed(&self, failure: AktorFailureInput) -> crate::Delivery {
        let receipt = self.control.record_failure(self.actor_id(), failure);
        self.stop_after_start(StopCause::Failure(receipt.0));
        receipt
    }

    pub(in crate::local) fn wake(&self) {
        self.control.wake();
    }

    pub(in crate::local) fn submit(&self, task: work::Task) {
        let control = &self.control;
        if !control.listening.get()
            || control.driver_loss.get().is_some()
            || control.frozen.get().is_some()
            || control.tasks.closed.get()
            || control.expired()
            || (self.is_stopping() && !task.required())
        {
            task.cancel();
            return;
        }

        control.tasks.push(task);
        control.wake();
    }

    pub(in crate::local) fn task_ended(&self, name: &str) {
        if !self.is_stopping() && self.control.ended_early.get().is_none() {
            *self.control.ended_task.borrow_mut() = Some(name.into());
            self.retire_self();
        }
    }

    pub(crate) fn retire_self(&self) {
        self.stop_after_start(StopCause::Retired(self.actor_id()));
    }

    pub(crate) fn is_stopping(&self) -> bool {
        self.control.stopping.get()
    }

    pub fn asked_to_stop(&self) -> bool {
        self.was_stopped()
    }

    pub(crate) async fn cleanup_turn(&self) -> bool {
        let changed = self.control.changed.listen();
        poll_fn(|cx| {
            changed.register(cx);
            if self.control.published.get()
                || self.control.driver_loss.get().is_some()
                || self.control.expired()
            {
                return Poll::Ready(false);
            }

            let Some(turn) = self
                .control
                .turn
                .get()
                .filter(|turn| turn.actor == self.actor_id())
            else {
                return Poll::Pending;
            };

            self.control.turn.set(Some(Turn {
                ending: true,
                ..turn
            }));
            Poll::Ready(true)
        })
        .await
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

    pub(crate) fn failed_start(&self) -> Option<FailureId> {
        self.control.report.borrow().failed_start()
    }

    pub(crate) fn was_stopped(&self) -> bool {
        self.control.report.borrow().was_stopped()
    }

    pub(crate) fn driver_failure(&self) -> Option<FailureId> {
        self.control.driver_loss.get()
    }

    pub(crate) fn driver_loss(&self) -> Option<StartFailure<Box<dyn Any>>> {
        let id = self.control.driver_loss.get()?;
        let report = self.control.report.borrow();
        let failure = report.failure(id)?;
        let error = crate::LaunchError {
            reason: crate::AktorStartReason::Stopping,
            failure_id: Some(id),
            init: None,
        };
        Some(below(error, failure.delivery.failure()))
    }

    pub(crate) fn startup_id(&self) -> Option<FailureId> {
        self.control
            .report
            .borrow()
            .failed_start_of(self.member.id)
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

    #[cold]
    pub fn caught(&self, payload: crate::waker::Payload) {
        #[cfg(feature = "std")]
        {
            let record = |payload: &_| {
                let failure = er_new!(crate::AktorFailureSource::GroupDriver, panics_in(payload));
                self.fail(AktorFailureInput::from_tree(failure));
            };

            record(&payload);
            dispose_with(payload, record);
        }
        #[cfg(not(feature = "std"))]
        let () = payload;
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
        let counts = failure.uncounted.is_none();
        let receipt = self.control.record_failure(self.actor_id(), failure);
        let id = receipt.0;
        if startup && self.control.driver_loss.get().is_none() {
            self.control
                .report
                .borrow_mut()
                .start_failed(self.member, id);
        }

        self.stop_with(StopCause::of(id, startup, counts));
        receipt
    }
}

impl<Clock: AktorGroupClock> Clone for AktorKillSwitch<Clock> {
    fn clone(&self) -> Self {
        Self {
            control: self.control.clone(),
            member: self.member,
        }
    }
}

enum WaitFor {
    Shutdown,
    Rollback,
}

struct Waiter<'a, Clock: AktorGroupClock>(&'a Control<Clock>);
impl<Clock: AktorGroupClock> Drop for Waiter<'_, Clock> {
    fn drop(&mut self) {
        if self.0.stopping.get() && !self.0.published.get() {
            self.0.wake();
        }
    }
}

impl<Clock: crate::local::clock::AktorGroupClock> AktorSetupGroup
    for crate::local::AktorGroup<Clock>
{
    type AktorKillSwitch = crate::local::AktorKillSwitch<Clock>;
    type App = Self;
    type Completion = LocalFuture<'static, CloseRecord>;

    type Ready<T: 'static> = LocalFuture<'static, T>;

    fn start_driver(&mut self) -> ErResult<(), AktorStartReason> {
        let driver = self.listen().er_with(|err| err.start_reason())?;
        let spawn = self.spawner.as_ref().er(AktorStartReason::not_started)?;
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
            let source = crate::AktorFailureSource::GroupDriver
                .er_save("startup error", error.er_snapshot());
            self.killswitch()
                .fail_startup(AktorFailureInput::from_tree(source));
            return Err(error);
        }

        Ok(())
    }

    fn registration(&self) -> Self {
        Self {
            stop_on_drop: false,
            spawner: None,
            rejected: self.rejected.clone(),
            control: self.control.clone(),
            member: self.member,
            owners: self.owners.clone(),
        }
    }

    fn into_app(self) -> Self {
        self
    }

    fn clone_app(app: &Self) -> Self {
        let mut group = app.registration();
        group.spawner = app.spawner.clone();
        group
    }

    fn close_app(app: &Self) -> Self::Completion {
        Self::stop(&app.killswitch());
        app.wait_until_closed()
    }

    fn track_member(&mut self) {
        self.control
            .report
            .borrow_mut()
            .track_member(&mut self.member);
    }

    fn record_unstarted(&self, name: &str, kind: AktorExecution) {
        self.killswitch().record_unstarted(name, kind);
    }

    fn startup_id(kill: &Self::AktorKillSwitch) -> Option<crate::FailureId> {
        kill.startup_id()
    }

    fn failed_start(kill: &Self::AktorKillSwitch) -> Option<FailureId> {
        kill.failed_start()
    }

    fn was_stopped(kill: &Self::AktorKillSwitch) -> bool {
        kill.was_stopped()
    }

    fn failure_text(kill: &Self::AktorKillSwitch, id: FailureId) -> Option<String> {
        let failure = kill.control.report.borrow().failure(id).cloned()?;
        Some(failure.report())
    }

    fn is_stopping(kill: &Self::AktorKillSwitch) -> bool {
        kill.is_stopping()
    }

    fn wait_stopping(kill: &Self::AktorKillSwitch) -> Self::Ready<()> {
        let kill = kill.clone();
        Box::pin(async move { kill.wait_stopping().await })
    }

    fn has_actor(kill: &Self::AktorKillSwitch, id: crate::ActorId) -> bool {
        let report = kill.control.report.borrow();
        report.actors.iter().any(|actor| actor.id == id)
    }

    fn killswitch(&self, _: crate::start_context::GroupCreation) -> Self::AktorKillSwitch {
        self.killswitch()
    }

    fn wait_until_closed(app: &Self) -> Self::Completion {
        app.wait_until_closed()
    }

    fn is_closed(app: &Self) -> bool {
        app.control.published.get()
    }

    fn running(app: &Self) -> Vec<crate::AktorRunning> {
        app.killswitch().running()
    }

    fn wait_rollback(&self) -> Self::Completion {
        self.wait_report(WaitFor::Rollback)
    }

    fn set_start_poll(_: &Self::AktorKillSwitch, _: StartPoll) {}

    fn stop(kill: &Self::AktorKillSwitch) {
        kill.stop_with(crate::StopCause::Requested);
    }

    fn asked_to_stop(app: &Self) -> bool {
        app.killswitch().asked_to_stop()
    }

    fn fail_app(app: &Self, failure: AktorFailureInput) -> Self::Completion {
        #[cfg(not(feature = "std"))]
        if app.control.frozen.get().is_some() {
            let (_, late) =
                app.control
                    .report
                    .borrow_mut()
                    .record_for(app.control.root, failure, true);
            let closed = app.wait_until_closed();

            return Box::pin(async move {
                let mut report = closed.await;
                report.failures.extend(late);
                report
            });
        }

        app.killswitch().fail(failure);
        app.wait_until_closed()
    }

    fn fail_startup(
        kill: &Self::AktorKillSwitch,
        failure: crate::AktorFailureInput,
    ) -> crate::FailureId {
        kill.fail_startup(failure)
    }

    fn fail(kill: &Self::AktorKillSwitch, failure: AktorFailureInput) -> crate::FailureId {
        kill.fail(failure)
    }

    crate::setup::group::startup_failures!();
}

shows! {
    [Clock: AktorGroupClock] AktorGroup<Clock>;
    [Clock: AktorGroupClock] AktorKillSwitch<Clock>;
}
