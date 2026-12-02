use super::super::*;

impl Inner {
    pub fn cancel_queued(&self, id: u64) {
        if self.active.get() == Some(id) {
            return;
        }

        let work = self.outstanding.borrow_mut().remove(&id);
        self.trim_queue();

        drop(work);
    }

    fn trim_queue(&self) {
        let outstanding = self.outstanding.borrow();
        let mut queue = self.queue.borrow_mut();

        while queue
            .front()
            .is_some_and(|id| !outstanding.contains_key(id))
        {
            queue.pop_front();
        }
        while queue.back().is_some_and(|id| !outstanding.contains_key(id)) {
            queue.pop_back();
        }

        // Remaining holes cost a scan only once they outnumber the live calls.
        if queue.len() > outstanding.len().saturating_mul(2) {
            queue.retain(|id| outstanding.contains_key(id));
        }
    }

    fn wake_sessions(&self) {
        let callbacks: Vec<_> = {
            let mut sessions = self.sessions.borrow_mut();
            sessions.retain(|session| session.strong_count() != 0);
            sessions.iter().filter_map(Weak::upgrade).collect()
        };

        for callback in callbacks {
            callback();
        }
    }

    pub fn register_session(&self, callback: &Rc<dyn Fn() -> bool>) {
        let mut sessions = self.sessions.borrow_mut();

        while sessions
            .last()
            .is_some_and(|session| session.strong_count() == 0)
        {
            sessions.pop();
        }

        if sessions.len() >= self.prune_at.get() {
            sessions.retain(|session| session.strong_count() != 0);
            self.prune_at.set(sessions.len().saturating_mul(2).max(64));
        }

        sessions.push(Rc::downgrade(callback));
    }

    pub fn recorded_failure(&self) -> Option<WireFailure> {
        self.finished
            .borrow()
            .as_ref()
            .and_then(|result| result.as_ref().err())
            .cloned()
            .or_else(|| {
                if self.setup_failure_pending.get() || self.cleanup_pending.get().is_some() {
                    return None;
                }
                self.failure.borrow().as_ref().cloned()
            })
    }

    pub fn reject_recorded(self: &Rc<Self>, error: WireFailure) {
        self.failure.borrow_mut().get_or_insert(error);
        self.shutdown();
    }

    fn record(&self, error: &mut WireFailure) {
        use crate::AktorWorkerPhase::*;
        let phase = match error.error.cause {
            WorkerCause::Setup | WorkerCause::InvalidSetup(_) => Setup,
            WorkerCause::Cleanup => Cleanup,
            _ => Transport,
        };
        let operation = self
            .active
            .get()
            .filter(|_| self.executing.get())
            .and_then(|id| {
                self.outstanding
                    .borrow()
                    .get(&id)
                    .map(|work| work.operation)
            });
        let phase = match (phase, operation) {
            (Transport, Some(operation)) => operation.phase(),
            (phase, _) => crate::AktorPhase::Worker(phase),
        };
        let id = self.record_at(phase, error);
        error.failure_id = Some(id);
    }

    pub fn record_at(&self, phase: crate::AktorPhase, error: &WireFailure) -> crate::FailureId {
        let startup = !matches!(
            phase,
            crate::AktorPhase::Worker(crate::AktorWorkerPhase::Cleanup)
        ) && !matches!(&*self.ready.borrow(), Some(Ok(())));
        let failure = error.failure(self.name.to_string(), phase);
        if startup {
            self.group.fail_startup(failure)
        } else {
            self.group.fail(failure)
        }
    }

    pub fn fail(self: &Rc<Self>, cause: WorkerCause) {
        self.fail_error(WireFailure::new(cause));
    }

    pub(crate) fn init_evidence(&self, evidence: crate::InitState) {
        self.group.init_evidence(evidence);
    }

    pub fn record_release(&self, failure: Option<&WireFailure>) {
        if let Some(failure) = failure {
            self.record_at(
                crate::AktorPhase::Worker(crate::AktorWorkerPhase::Cleanup),
                failure,
            );
        }
    }

    pub fn cleanup_pending(self: &Rc<Self>, mut error: WireFailure) {
        let id = self.record_at(
            crate::AktorPhase::Worker(crate::AktorWorkerPhase::Cleanup),
            &error,
        );
        if self.retirement.borrow().is_some() || self.cleanup_pending.get().is_some() {
            return;
        }
        self.cleanup_pending.set(Some(id));
        error.failure_id = Some(id);
        self.end_unconfirmed();
        self.failure.borrow_mut().get_or_insert(error);
    }

    pub fn setup_pending(self: &Rc<Self>, mut failure: WireFailure) {
        if self.ready.borrow().is_some() || self.retirement.borrow().is_some() {
            self.record(&mut failure);
            return;
        }

        self.init_entered.set(true);
        self.setup_failure_pending.set(true);
        self.accepted.set(true);
        self.init_evidence(crate::InitState::Entered);
        self.record(&mut failure);
        *self.failure.borrow_mut() = Some(failure.clone().discard_payload());
        self.publish_failure(ReadyFailure::entered(failure));
    }

    pub fn setup_failed(self: &Rc<Self>, failure: ReadyFailure) {
        if matches!(*self.ready.borrow(), Some(Ok(()))) {
            self.fail(WorkerCause::Protocol);
            return;
        }

        self.accepted.set(true);
        self.initialize.borrow_mut().take();

        if self.setup_failure_pending.replace(false) {
            let error = self
                .failure
                .borrow()
                .clone()
                .unwrap_or_else(|| failure.error.discard_payload());
            self.end_unconfirmed();
            self.close_with_error(error, false);
        } else {
            self.fail_start(failure);
        }
    }

    pub fn script_failed(
        self: &Rc<Self>,
        exit: ScriptExit,
        detail: impl FnOnce(WorkerError) -> ErTree<WorkerError>,
    ) {
        if self.retirement.borrow().is_some() {
            let error = WorkerError::new(WorkerCause::Crashed);
            self.record(&mut detail(error).into());
            return;
        }

        match exit {
            ScriptExit::Running => {}
            ScriptExit::Aborted => self.retire_worker(OwnerExit::Terminated),
        }

        let starting = self.ready.borrow().is_none();
        if starting && !self.accepted.get() {
            let error = WorkerError::new(WorkerCause::Setup);
            self.fail_start(ReadyFailure::not_run(detail(error).into()));
        } else {
            let cause = if starting {
                WorkerCause::Setup
            } else {
                WorkerCause::Crashed
            };
            let error = WorkerError::new(cause);
            let mut failure = detail(error).into();
            self.record(&mut failure);
            self.end_unconfirmed();
            self.close_with_error(failure, false);
        }

        match exit {
            ScriptExit::Running => {}
            ScriptExit::Aborted => self.release_transport(),
        }
    }

    pub fn setup_retired(self: &Rc<Self>) {
        if self.retirement.borrow().is_some() {
            return;
        }

        if self.shutdown_sent.get()
            && self.accepted.get()
            && self.ready.borrow().is_none()
            && !self.failed.get()
            && self.outstanding.borrow().is_empty()
        {
            let stopped = WireFailure::new(WorkerCause::Closed);
            self.init_evidence(crate::InitState::Entered);
            self.publish_failure(ReadyFailure {
                reason: crate::AktorStartReason::Stopping,
                ..ReadyFailure::entered(stopped)
            });
            self.finish(Ok(()));
            return;
        }

        if matches!(*self.ready.borrow(), Some(Ok(())))
            || !self.failed.get()
            || !self.outstanding.borrow().is_empty()
            || self.initialize.borrow().is_some()
            || self.setup_failure_pending.get()
        {
            self.fail(WorkerCause::Protocol);
            return;
        }

        self.finish(Ok(()));
    }

    pub fn publish_failure(&self, failure: ReadyFailure) {
        self.ready.send_replace(Some(Err(failure)));
    }

    pub fn fail_start(self: &Rc<Self>, mut failure: ReadyFailure) {
        // A JavaScript catch can report the same error again with only its text.
        if self.ready.borrow().is_some() {
            self.fail(WorkerCause::Protocol);
            return;
        }

        self.init_evidence(failure.evidence);
        self.record(&mut failure.error);
        let error = failure.error.clone().discard_payload();
        self.end_unconfirmed();
        self.publish_failure(failure);
        self.close_with_error(error, false);
    }

    pub fn fail_error(self: &Rc<Self>, error: WireFailure) {
        self.close_with_error(error, true);
    }

    pub fn close_with_error(self: &Rc<Self>, mut error: WireFailure, report: bool) {
        if self.finished.borrow().is_some() || self.failed.replace(true) {
            if report {
                self.record(&mut error);
            }
            return;
        }

        if report {
            self.record(&mut error);
        }
        self.closed.set(true);
        self.count.close();
        self.bytes.close();

        if self.ready.borrow().is_none() {
            let mut startup = error.clone();
            if matches!(error.error.cause, WorkerCause::Setup) {
                error.error.data = None;
                self.end_unconfirmed();
            } else {
                startup.error.data = None;
            }

            let failure = if self.init_entered.get() {
                ReadyFailure::entered(startup)
            } else {
                startup.into()
            };
            self.publish_failure(failure);
        }

        let active = self.active.get();

        for (id, mut work) in self.outstanding.replace(HashMap::new()) {
            let uncertain = active == Some(id);

            if let Some(service) = work.service.take() {
                service.answer(Err(error.clone()), &core::convert::identity);
            }

            if let Some(answer) = work.answer.take() {
                answer(Err(error.clone()), &core::convert::identity);
            }

            if uncertain {
                self.uncertain.borrow_mut().push(work);
            }
        }

        self.queue.borrow_mut().clear();
        self.active.set(None);
        self.executing.set(false);
        self.publish(Err(error));
        self.wake_sessions();

        self.continue_shutdown(false);
    }

    pub fn end_returned(
        self: &Rc<Self>,
        mut result: Result<(), WireFailure>,
    ) -> Result<(), WireFailure> {
        if let Err(error) = &mut result {
            if let Some(id) = self.cleanup_pending.take() {
                error.failure_id = Some(id);
            } else {
                let id = self.record_at(
                    crate::AktorPhase::Worker(crate::AktorWorkerPhase::Cleanup),
                    error,
                );
                error.failure_id = Some(id);
            }
        }

        self.end.send_replace(End::Returned(result.clone()));
        result
    }

    pub fn finish(self: &Rc<Self>, result: Result<(), WireFailure>) {
        if self.retirement.borrow().is_some() {
            return;
        }

        self.retire_worker(OwnerExit::Released);
        self.publish(result);
        self.wake_sessions();
        self.release_transport();
    }

    fn release_transport(&self) {
        self.uncertain.borrow_mut().clear();
        self.buffers.clear();
        self.retained.borrow_mut().take();
    }

    fn publish(&self, result: Result<(), WireFailure>) {
        let first = self.failure.borrow_mut().take();
        if self.finished.borrow().is_none() {
            self.finished.send_replace(Some(first.map_or(result, Err)));
        }
    }

    fn shutdown_message(&self) -> Option<Incoming> {
        let until = self.group.granted_end_deadline()?;
        (crate::group::Instant::now() < until).then(|| Incoming::Shutdown {
            deadline_ns: until.as_nanos(),
        })
    }

    pub fn abandon(self: &Rc<Self>) {
        let lost_call = self.active.get().is_some();
        self.close_with_error(WireFailure::new(WorkerCause::Closed), lost_call);

        if self.retirement.borrow().is_none() {
            self.shutdown_sent.set(true);
            // An elapsed deadline drops the worker's work without starting a missed end.
            let shutdown = Incoming::Shutdown { deadline_ns: 0 };
            if let Err(error) = post(self.worker.as_ref(), &self.buffers, &shutdown) {
                self.record(&mut PostErr::failure(error));
            }
        }
    }

    pub fn pump(self: &Rc<Self>) {
        if self.failed.get()
            || self.pump_scheduled.get()
            || self.active.get().is_some()
            || !matches!(*self.ready.borrow(), Some(Ok(())))
            || self.finished.borrow().is_some()
        {
            return;
        }

        for _ in 0..64 {
            self.trim_queue();
            let next = self.queue.borrow_mut().pop_front();
            let Some(id) = next else {
                if self.closed.get()
                    && let Some(shutdown) = self.shutdown_message()
                    && !self.shutdown_sent.replace(true)
                    && let Err(error) = post(self.worker.as_ref(), &self.buffers, &shutdown)
                {
                    self.fail_error(PostErr::failure(error));
                }

                return;
            };

            let work = self.outstanding.borrow_mut().remove(&id);
            let Some(mut work) = work else {
                self.fail(WorkerCause::Protocol);
                return;
            };

            self.active.set(Some(id));
            let input = if let Some(service) = &work.service {
                match service
                    .take()
                    .er_with(|err| WorkerError::new(err.cause.clone()))
                {
                    Ok(Some(input)) => Some(Incoming::Call {
                        id,
                        operation: service.operation().into(),
                        input,
                    }),
                    Ok(None) => None,
                    Err(error) => {
                        self.active.set(None);
                        let record = |mut error: WireFailure| {
                            error.failure_id = Some(self.record_at(work.operation.phase(), &error));
                            error
                        };
                        if let Some(error) = service.answer(Err(error.into()), &record) {
                            self.reject_recorded(error);
                        }

                        continue;
                    }
                }
            } else {
                work.input.take()
            };

            if self.failed.get() {
                // A user codec may close the worker while it has this service out of the queue.
                if let Some(service) = work.service {
                    let error = self
                        .finished
                        .borrow()
                        .as_ref()
                        .and_then(|result| result.as_ref().err().cloned());
                    let cause = error.unwrap_or_else(|| WireFailure::new(WorkerCause::Closed));
                    service.answer(Err(cause), &core::convert::identity);
                }
                return;
            }

            if let Some(input) = input {
                self.outstanding.borrow_mut().insert(id, work);

                if let Err(error) = post(self.worker.as_ref(), &self.buffers, &input) {
                    self.active.set(None);
                    self.fail_error(PostErr::failure(error));
                }

                return;
            }

            self.active.set(None);
            drop(work);
        }

        self.pump_scheduled.set(true);

        let inner = self.clone();

        wasm_bindgen_futures::spawn_local(async move {
            gloo_timers::future::TimeoutFuture::new(0).await;
            inner.pump_scheduled.set(false);
            inner.pump();
        });
    }

    pub fn shutdown(self: &Rc<Self>) {
        if !self.accepted.get() && self.ready.borrow().is_none() {
            let error = WireFailure::new(WorkerCause::Closed);
            self.initialize.borrow_mut().take();
            self.end_unconfirmed();
            self.ready
                .send_replace(Some(Err(ReadyFailure::not_run(error.clone()))));
            self.retire_worker(OwnerExit::Released);
            self.close_with_error(error, false);
            self.release_transport();
            return;
        }

        if self.retirement.borrow().is_some() {
            return;
        }
        if !self.closed.replace(true) {
            self.count.close();
            self.bytes.close();
            self.wake_sessions();
        }

        if self.ready.borrow().is_none() {
            if let Some(shutdown) = self.shutdown_message()
                && !self.shutdown_sent.replace(true)
                && let Err(error) = post(self.worker.as_ref(), &self.buffers, &shutdown)
            {
                self.fail_error(PostErr::failure(error));
            }
            return;
        }

        // Accepted calls still run. Wake the active worker turn if a missing reply holds its state.
        if (self.active.get().is_some() || !self.queue.borrow().is_empty())
            && let Err(error) = post(self.worker.as_ref(), &self.buffers, &Incoming::Closing)
        {
            self.fail_error(PostErr::failure(error));
            return;
        }

        self.continue_shutdown(false);
    }

    fn end_unconfirmed(&self) {
        self.end.send_if_modified(|end| {
            if matches!(end, End::Returned(_)) {
                return false;
            }
            *end = End::Unconfirmed;
            true
        });
    }

    fn retire_worker(&self, status: OwnerExit) {
        if self.retirement.borrow().is_none() {
            if matches!(*self.end.borrow(), End::Waiting) {
                self.end_unconfirmed();
            }
            if (status == OwnerExit::Terminated || !self.accepted.get())
                && let Some(worker) = &self.worker
            {
                worker.terminate();
            }
            self.retirement.send_replace(Some(status));
        }
    }

    pub fn continue_shutdown(self: &Rc<Self>, force: bool) {
        if self.retirement.borrow().is_some() {
            return;
        }

        if force && self.stuck == crate::AktorStuck::Kill {
            self.retire_worker(OwnerExit::Terminated);
            self.release_transport();

            return;
        }

        if self.failed.get() {
            if !self.accepted.get() {
                self.retire_worker(OwnerExit::Terminated);
                self.release_transport();
            } else if !(force && self.shutdown_sent.get())
                && let Some(shutdown) = self.shutdown_message()
            {
                self.shutdown_sent.set(true);
                if let Err(error) = post(self.worker.as_ref(), &self.buffers, &shutdown) {
                    self.record(&mut PostErr::failure(error));
                }
            }

            return;
        }

        let inner = self.clone();

        wasm_bindgen_futures::spawn_local(async move {
            if observe(inner.ready.subscribe()).await.is_ok() {
                inner.pump();
            }
        });
    }
}
impl Drop for Inner {
    fn drop(&mut self) {
        if let Some(worker) = &self.worker {
            worker.set_onmessage(None);
            worker.set_onerror(None);
        }
        self.retire_worker(OwnerExit::Terminated);
    }
}

#[derive(Er)]
pub(in crate::worker::browser) struct PostErr {
    cause: WorkerCause,
    #[er(default)]
    exception: Option<JsData>,
}
impl PostErr {
    pub fn failure(tree: ErTree<Self>) -> WireFailure {
        tree.er_with(|err| WorkerError::new(err.cause.clone()))
            .into()
    }
}
pub fn post(
    worker: Option<&web_sys::Worker>,
    buffers: &Buffers,
    input: &Incoming,
) -> ErResult<(), PostErr> {
    let worker = worker.er(|| PostErr::new(WorkerCause::Closed, None))?;

    let buffer = buffer::incoming(input, buffers).er_with(|err| PostErr::new(err.cause(), None))?;
    let sent = if !buffer::transfer(&buffer) {
        worker.post_message(&buffer)
    } else {
        let transfers = js_sys::Array::new();

        transfers.push(&buffer);
        worker.post_message_with_transfer(&buffer, &transfers)
    };

    sent.er_val(|exception| PostErr {
        cause: WorkerCause::Transport,
        exception: Some(exception.into()),
    })
}
