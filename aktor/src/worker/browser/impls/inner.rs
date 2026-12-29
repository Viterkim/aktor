use super::super::*;
use crate::{
    AktorExecution, AktorFailureSource, AktorPhase, AktorWorkerPhase,
    group::Instant,
    report::{PushesNeverRan, SHUTDOWN_CUT},
};

impl Inner {
    fn wake_sessions(&self) {
        for callback in self.sessions.active() {
            callback();
        }
    }

    pub fn record_call_error(
        &self,
        operation: AktorOperation,
        mut error: WireFailure,
    ) -> WireFailure {
        error.failure_id = Some(self.record_at(operation.phase(), &error));
        error
    }

    pub fn remember_failure(&self, error: WireFailure) {
        self.first_failure.borrow_mut().get_or_insert(error);
    }

    fn record(&self, error: &mut WireFailure) {
        let operation = self.running().filter(|_| self.executing.get());
        self.record_during(operation.map(AktorOperation::phase), error);
    }

    fn record_during(&self, during: Option<AktorPhase>, error: &mut WireFailure) {
        let phase = match error.cause {
            WorkerCause::Setup | WorkerCause::InvalidSetup(_) => {
                AktorPhase::Worker(AktorWorkerPhase::Setup)
            }
            WorkerCause::Cleanup => AktorPhase::Worker(AktorWorkerPhase::Cleanup),
            _ => during.unwrap_or(AktorPhase::Worker(AktorWorkerPhase::Transport)),
        };
        error.failure_id = Some(self.record_at(phase, error));
    }

    pub fn source(&self, phase: AktorPhase) -> AktorFailureSource<()> {
        AktorFailureSource::actor((), &*self.name, AktorExecution::BrowserWebWorker, phase)
    }

    pub fn record_at(&self, phase: AktorPhase, error: &WireFailure) -> crate::FailureId {
        let startup = !matches!(phase, AktorPhase::Worker(AktorWorkerPhase::Cleanup))
            && !matches!(&*self.ready.borrow(), Some(Ok(())));
        let failure = error.failure(self.source(phase));
        if startup {
            self.group.fail_startup(failure)
        } else {
            self.group.fail(failure)
        }
    }

    fn running(&self) -> Option<AktorOperation> {
        self.operation(self.active.get()?)
    }

    fn operation(&self, id: u64) -> Option<AktorOperation> {
        Some(self.outstanding.borrow().get(id)?.operation)
    }

    pub fn unexpected(&self, message: &str) -> WorkerCause {
        let expected = match &*self.ready.borrow() {
            None if self.accepted.get() => "Ready",
            None => "Configure",
            Some(Err(_)) => "SetupRetired",
            Some(Ok(())) => match &*self.end.borrow() {
                End::Returned(_) => "Retired",
                End::Waiting(_) if self.shutdown_sent.get() => "Finished",
                End::Waiting(_) if self.active.get().is_some() => "Answer",
                End::Waiting(_) => "no message",
            },
        };

        let operation = self.running().map(|operation| operation.name.to_owned());
        WorkerCause::unexpected_message(message, expected, operation)
    }

    pub fn wrong_call(&self, message: &str, id: u64) -> WorkerCause {
        let operation = self.running().map(|operation| operation.name.to_owned());
        WorkerCause::wrong_call(message, id, self.active.get(), operation)
    }

    #[track_caller]
    pub fn fail_cause(self: &Rc<Self>, cause: WorkerCause) {
        self.fail(WireFailure::new(cause));
    }

    #[track_caller]
    pub fn setup_failed(self: &Rc<Self>, message: &str, mut failure: ReadyFailure) {
        if matches!(*self.ready.borrow(), Some(Ok(()))) {
            let error = self.unexpected(message);
            self.fail(WireFailure::from_tree(
                error.er_save("what the worker reported", failure.error.report),
            ));
            return;
        }

        self.accepted.set(true);

        if self.ready.borrow().is_some() {
            self.fail(failure.error);
            return;
        }

        self.group.init_evidence(failure.evidence);
        self.record(&mut failure.error);
        let mut error = failure.error.clone();
        error.data = None;
        self.publish_failure(failure);
        self.close_with_error(error, false);
    }

    pub fn script_failed(
        self: &Rc<Self>,
        exit: ScriptExit,
        polled: Polled,
        detail: impl FnOnce(WorkerCause) -> ErTree<WorkerCause>,
    ) {
        match exit {
            ScriptExit::Running => {}
            ScriptExit::Aborted => self.retire_worker(OwnerExit::Terminated),
        }

        let starting = self.ready.borrow().is_none();
        let (cause, during) = match polled {
            Polled::End => (WorkerCause::Cleanup, None),
            Polled::Call(id) => (
                WorkerCause::Crashed,
                self.operation(id).map(AktorOperation::phase),
            ),
            Polled::Turn => (WorkerCause::Crashed, Some(AktorPhase::Turn)),
            Polled::Nothing | Polled::Actor if starting => (WorkerCause::Setup, None),
            Polled::Nothing | Polled::Actor => (WorkerCause::Crashed, None),
        };
        let mut failure = WireFailure::from_tree(detail(cause));
        self.record_during(during, &mut failure);
        self.close_with_error(failure, false);

        match exit {
            ScriptExit::Running => {}
            ScriptExit::Aborted => {
                self.retained.take();
            }
        }
    }

    pub fn setup_retired(self: &Rc<Self>) {
        if self.retirement.borrow().is_some() {
            return;
        }

        let stopped =
            self.shutdown_sent.get() && self.ready.borrow().is_none() && !self.failed.get();
        let failed = self.failed.get() && !matches!(*self.ready.borrow(), Some(Ok(())));
        if !(stopped || failed) || !self.accepted.get() || !self.outstanding.borrow().is_empty() {
            self.fail_cause(self.unexpected("SetupRetired"));
            return;
        }

        if stopped {
            let error = WireFailure::new(WorkerCause::Closed);
            self.group.init_evidence(InitState::Entered);
            self.publish_failure(ReadyFailure {
                reason: AktorStartReason::Stopping,
                ..ReadyFailure::entered(error)
            });
        }
        self.finish(Ok(()));
    }

    fn publish_failure(&self, failure: ReadyFailure) {
        self.ready.send_replace(Some(Err(failure)));
    }

    // Startup errors can contain secrets and `ready` lives as long as the last handle.
    pub fn forget_start_error(&self) {
        self.ready.send_if_modified(|ready| {
            if let Some(Err(failure)) = ready {
                failure.error.data = None;
            }
            false
        });
    }

    pub fn fail(self: &Rc<Self>, error: WireFailure) {
        self.close_with_error(error, true);
    }

    fn close_with_error(self: &Rc<Self>, mut error: WireFailure, report: bool) {
        let already_closed = self.finished.get().is_some() || self.failed.replace(true);
        if report {
            self.record(&mut error);
        }
        if already_closed {
            return;
        }

        self.closed.set(true);

        if self.ready.borrow().is_none() {
            let mut startup = error.clone();
            if error.cause == WorkerCause::Setup {
                error.data = None;
            } else {
                startup.data = None;
            }

            let failure = if self.init_entered.get() {
                ReadyFailure::entered(startup)
            } else if self.accepted.get() {
                startup.into()
            } else {
                self.group.init_evidence(InitState::NeverEntered);
                ReadyFailure::not_run(startup)
            };
            self.publish_failure(failure);
        }

        let active = self.active.get();
        let outstanding = self.outstanding.take();
        let pushed = outstanding
            .0
            .iter()
            .filter_map(|(id, work)| match work.job {
                Job::Call {
                    kind: CallKind::Pushed,
                    ..
                } if active != Some(*id) => Some(work.operation),
                Job::Call { .. } | Job::Latest(_) => None,
            });
        if let Some(lost) = PushesNeverRan::of(pushed) {
            self.group
                .fail(lost.failure(self.source(AktorPhase::Runner)));
        }

        for (_, work) in outstanding.0 {
            match work.job {
                Job::Latest(Some(service)) => {
                    service.answer(Err(error.clone()), &core::convert::identity);
                }
                Job::Call {
                    answer: Some(answer),
                    ..
                } => {
                    answer(Err(error.clone()), &core::convert::identity);
                }
                Job::Latest(None) | Job::Call { answer: None, .. } => {}
            }
        }

        self.queue.replace(Queue::default());
        self.active.set(None);
        self.executing.set(false);
        self.publish(Err(error));
        self.wake_sessions();

        self.continue_shutdown();
    }

    pub fn end_returned(
        self: &Rc<Self>,
        mut result: Result<(), WireFailure>,
    ) -> Result<(), WireFailure> {
        let early = self.ended_early();
        if let Err(error) = &mut result {
            self.record(error);
        }
        self.end.replace(End::Returned(result.clone()));

        if early && let Err(error) = &result {
            self.close_with_error(error.clone(), false);
        }
        result
    }

    fn ended_early(&self) -> bool {
        !self.shutdown_sent.get()
            || self.ready.borrow().is_none()
            || !self.outstanding.borrow().is_empty()
    }

    pub fn worker_finished(self: &Rc<Self>, result: Result<(), WireFailure>) {
        if result.is_ok() && !self.failed.get() && self.ended_early() {
            self.fail_cause(self.unexpected("Finished"));
        }

        let result = self.end_returned(result);
        self.finish(result);
    }

    pub fn finish(self: &Rc<Self>, result: Result<(), WireFailure>) {
        if self.retirement.borrow().is_some() {
            return;
        }

        self.retire_worker(OwnerExit::Released);
        self.publish(result);
        self.wake_sessions();
        self.retained.take();
    }

    fn publish(&self, result: Result<(), WireFailure>) {
        let first = self.first_failure.take();
        let _ = self.finished.set(first.map_or(result, Err));
    }

    fn shutdown_message(&self) -> Option<Incoming> {
        let deadline = self.group.granted_end_deadline()?;
        Some(Incoming::Shutdown {
            deadline_ns: deadline.map(Instant::as_nanos),
        })
    }

    fn send_shutdown(self: &Rc<Self>) {
        if let Some(shutdown) = self.shutdown_message()
            && !self.shutdown_sent.replace(true)
            && let Err(error) = self.post(&shutdown)
        {
            self.fail(WireFailure::from_tree(error));
        }
    }

    pub fn cut(self: &Rc<Self>) -> bool {
        if let Some(status) = *self.retirement.borrow() {
            return status == OwnerExit::Terminated;
        }

        self.past_grace.set(true);
        self.retire_worker(OwnerExit::Terminated);

        if let End::Waiting(Some(message)) = &*self.end.borrow() {
            self.record_at(
                AktorPhase::Worker(AktorWorkerPhase::Cleanup),
                &WireFailure::cleanup(message),
            );
        }

        let mut error = WireFailure::from_tree(er_new!(WorkerCause::Closed, SHUTDOWN_CUT));
        if self.active.get().is_some() {
            let operation = self.running().filter(|_| self.executing.get());
            let phase = operation.map_or(
                AktorPhase::Worker(AktorWorkerPhase::Transport),
                AktorOperation::phase,
            );
            let cut = er_new!(self.source(phase), SHUTDOWN_CUT);
            error.failure_id = Some(self.group.fail(crate::AktorFailureInput::from_tree(cut)));
        }

        self.close_with_error(error, false);
        self.retained.take();
        true
    }

    pub fn pump(self: &Rc<Self>) {
        if self.failed.get()
            || self.pump_held.get()
            || !matches!(*self.ready.borrow(), Some(Ok(())))
            || self.finished.get().is_some()
            || self.active.get().is_some()
        {
            return;
        }

        let next = self.queue.borrow_mut().start_next();
        let Some(id) = next else {
            if self.closed.get() {
                self.send_shutdown();
            }
            return;
        };

        let Some(input) = self.take_input(id) else {
            return;
        };
        self.active.set(Some(id));
        match self.post(&input) {
            Ok(()) => self.executing.set(!self.sends_started.get()),
            Err(error) => {
                self.active.set(None);
                self.fail(WireFailure::from_tree(error));
            }
        }
    }

    pub fn shutdown(self: &Rc<Self>) {
        if !self.accepted.get() && self.ready.borrow().is_none() {
            self.retire_worker(OwnerExit::Released);
            self.close_with_error(WireFailure::new(WorkerCause::Closed), false);
            self.retained.take();
            return;
        }

        if self.retirement.borrow().is_some() {
            return;
        }
        if !self.closed.replace(true) {
            self.wake_sessions();
        }

        if self.ready.borrow().is_none() {
            self.send_shutdown();
            return;
        }

        if (self.active.get().is_some() || !self.queue.borrow().calls.is_empty())
            && let Err(error) = self.post(&Incoming::Closing)
        {
            self.fail(WireFailure::from_tree(error));
            return;
        }

        self.continue_shutdown();
    }

    fn retire_worker(&self, status: OwnerExit) {
        if self.retirement.borrow().is_some() {
            return;
        }

        if let Some(transport) = self.transport.take() {
            transport.worker.set_onmessage(None);
            transport.worker.set_onerror(None);

            if status == OwnerExit::Terminated || !self.accepted.get() {
                transport.worker.terminate();
            }
        }

        self.retirement.send_replace(Some(status));
    }

    pub fn continue_shutdown(self: &Rc<Self>) {
        if self.retirement.borrow().is_some() {
            return;
        }

        if self.failed.get() {
            if !self.accepted.get() {
                self.retire_worker(OwnerExit::Terminated);
                self.retained.take();
            } else if let Some(shutdown) = self.shutdown_message() {
                self.shutdown_sent.set(true);
                if let Err(error) = self.post(&shutdown) {
                    self.record(&mut WireFailure::from_tree(error));
                }
            }

            return;
        }

        let inner = self.clone();

        wasm_bindgen_futures::spawn_local(async move {
            if wait_ready(inner.ready.subscribe()).await.is_ok() {
                inner.pump();
            }
        });
    }

    #[track_caller]
    pub fn post(&self, input: &Incoming) -> ErResult<(), WorkerCause> {
        let port = self
            .transport
            .borrow()
            .as_ref()
            .map(|transport| transport.port.clone())
            .er(WorkerCause::closed)?;

        port.incoming(input).er_with(|err| err.cause())
    }
}
impl Drop for Inner {
    fn drop(&mut self) {
        self.retire_worker(OwnerExit::Terminated);
    }
}
