use super::super::*;
#[cfg(feature = "std")]
use crate::local::panic::{capture_each, discard, wake_each};

impl<S> Inner<S> {
    pub fn has_work(&self) -> bool {
        !self.queue.borrow().is_empty() || !self.services.borrow().is_empty()
    }

    pub fn cancel_service(&self, id: usize) {
        let message = self.services.borrow_mut().cancel(id);
        drop(message);
    }

    pub fn close(&self) {
        #[cfg(feature = "std")]
        let Some(waiting) = self.jobs.stop.flag.close() else {
            return;
        };
        #[cfg(not(feature = "std"))]
        if !self.jobs.open.replace(false) {
            return;
        }

        // Each `on_stop` callback and stop wait runs on its own. One that panics is reported like
        // a native one and the rest still run.
        #[cfg(feature = "std")]
        {
            let report = |payload: &_| self.jobs.save_panic(crate::AktorPhase::Background, payload);
            let callbacks = core::iter::from_fn(|| self.jobs.stop.flag.next_callback());
            let callbacks = capture_each(callbacks, |run| run(), report);
            let waiting = capture_each(waiting, Waker::wake, report);

            let caught = self.jobs.stop.take_caught();
            self.report_caught([callbacks, waiting].into_iter().flatten().chain(caught));
        }

        let owner = || self.wake_owner();
        let space = || self.jobs.wake(&self.space);
        let closed = || self.jobs.wake(&self.jobs.closed);
        self.notify(&[&owner, &space, &closed]);
    }

    /// `wake` for a single waker someone handed this owner.
    pub fn wake_one(&self, waker: Waker) {
        #[cfg(feature = "std")]
        wake_each([waker], |payload| {
            self.jobs.save_panic(crate::AktorPhase::Drop, payload)
        });
        #[cfg(not(feature = "std"))]
        waker.wake();
    }

    #[cfg(feature = "std")]
    fn report_caught(&self, caught: impl IntoIterator<Item = Box<dyn core::any::Any + Send>>) {
        for payload in caught {
            self.jobs
                .save_panic(crate::AktorPhase::Background, &payload);
            self.dispose_panic(payload);
        }
    }

    /// Poll as this owner: `aktor_stopping()` answers with its mailbox closing.
    pub fn enter<T>(&self, poll: impl FnOnce() -> T) -> T {
        #[cfg(feature = "std")]
        let _entered = Entered {
            inner: self,
            previous: crate::stopping::enter(self.jobs.clone()),
        };

        poll()
    }

    /// Joins a group as `name`. A stop callback panic after the owner finished names it too.
    pub fn set_group(
        &self,
        name: impl Into<Rc<str>>,
        kind: crate::AktorExecution,
        group: StopSignal,
    ) {
        let name = name.into();

        #[cfg(feature = "std")]
        self.jobs.stop.set_owner(String::from(&*name), kind);
        self.jobs.completion.set_group(name, kind, group);
    }

    fn notify(&self, actions: &[&dyn Fn()]) {
        let sessions: &dyn Fn() = &|| self.wake_sessions();
        let actions = actions.iter().copied().chain(core::iter::once(sessions));

        #[cfg(feature = "std")]
        {
            let primary = capture_each(
                actions,
                |action| action(),
                |payload| self.jobs.save_panic(crate::AktorPhase::Drop, payload),
            );

            if let Some(payload) = primary {
                // Drop impls notify too, a second panic while unwinding would abort.
                if std::thread::panicking() {
                    self.jobs.save_panic(crate::AktorPhase::Drop, &payload);
                    self.dispose_panic(payload);
                } else {
                    std::panic::resume_unwind(payload);
                }
            }
        }
        #[cfg(not(feature = "std"))]
        for action in actions {
            action();
        }
    }

    fn wake_sessions(&self) {
        let callbacks: alloc::vec::Vec<_> = {
            let mut sessions = self.sessions.borrow_mut();
            sessions.retain(|session| session.strong_count() != 0);
            sessions.iter().filter_map(Weak::upgrade).collect()
        };

        #[cfg(feature = "std")]
        if let Some(payload) = capture_each(
            callbacks,
            |callback| {
                callback();
            },
            |payload| self.jobs.save_panic(crate::AktorPhase::Drop, payload),
        ) {
            // Drop impls notify too, a second panic while unwinding would abort.
            if std::thread::panicking() {
                self.jobs.save_panic(crate::AktorPhase::Drop, &payload);
                self.dispose_panic(payload);
            } else {
                std::panic::resume_unwind(payload);
            }
        }
        #[cfg(not(feature = "std"))]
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

    pub fn service(&self, message: Message<S>) {
        let id = message.job.service_id();
        self.services.borrow_mut().push(message, id);
        self.wake_owner();
    }

    pub fn enqueue(&self, message: impl FnOnce() -> Message<S>) -> bool {
        let mut queue = self.queue.borrow_mut();

        if queue.len() == self.capacity {
            return false;
        }

        queue.push_back(message());
        drop(queue);
        self.wake_owner();
        true
    }

    fn wake_owner(&self) {
        let wake = self.owner_waker.take();
        if let Some(wake) = wake {
            wake.wake();
        }
    }

    pub(in crate::local) fn lost(&self, id: Option<crate::FailureId>) {
        if id.is_some() {
            self.jobs.completion.lost.set(true);
        }
    }

    pub(in crate::local) fn cancelled(&self) {
        if !self.jobs.completion.lost.get() {
            let (error, report) = OwnerError::<()>::Cancelled.observed();
            self.lost(self.fail(&error, &report));
        }
    }

    pub fn fail<E>(
        &self,
        error: &OwnerError<E>,
        report: &OwnerFailure,
    ) -> Option<crate::FailureId> {
        use crate::AktorPhase;
        let phase = match error {
            OwnerError::SetupDiagnostic { id } => return Some(*id),
            OwnerError::CleanupFailure { id: Some(id) } => return Some(*id),
            OwnerError::SetupPanic => return None,
            OwnerError::Setup(_) => AktorPhase::Start,
            OwnerError::Cleanup(_) | OwnerError::CleanupFailure { .. } => AktorPhase::End,
            OwnerError::Runner => AktorPhase::Runner,
            OwnerError::Cancelled => {
                if let Some((_, _, group)) = self.jobs.completion.group.borrow().as_ref()
                    && group.is_stopping()
                {
                    return group.driver_failure();
                }
                AktorPhase::Runner
            }
        };

        Some(
            self.jobs
                .completion
                .record(phase, crate::types::Recorded::Local(report.clone()))
                .0,
        )
    }

    pub fn discard_queued(&self) {
        self.close();
        let queued = core::mem::take(&mut *self.queue.borrow_mut());
        let services = core::mem::take(&mut *self.services.borrow_mut());
        #[cfg(feature = "std")]
        let primary = discard(
            queued.into_iter().chain(services.into_messages()),
            |payload| {
                self.jobs.save_panic(crate::AktorPhase::Drop, payload);
            },
        );
        #[cfg(not(feature = "std"))]
        for message in queued.into_iter().chain(services.into_messages()) {
            drop(message);
        }
        #[cfg(feature = "std")]
        if let Some(payload) = primary {
            std::panic::resume_unwind(payload);
        }
    }
}

impl<S> OwnerState<S> {
    pub fn finish<E>(&self, result: Result<(), Observed<E>>) {
        #[cfg(feature = "std")]
        let mut primary =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| self.close())).err();
        #[cfg(not(feature = "std"))]
        self.close();

        if self.result.outcome.borrow().is_some() {
            #[cfg(feature = "std")]
            if let Some(payload) = primary {
                std::panic::resume_unwind(payload);
            }

            return;
        }

        let mut completion = CompletionGuard {
            inner: self,
            failure: result.as_ref().err().cloned(),
            armed: true,
        };

        #[cfg(feature = "std")]
        for discard in [Inner::discard_queued, Inner::discard_jobs] {
            if let Err(payload) =
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| discard(self)))
            {
                match primary {
                    Some(_) => {
                        self.report_panic(crate::AktorPhase::Drop, &payload, true);
                        self.dispose_panic(payload);
                    }
                    None => primary = Some(payload),
                }
            }
        }
        #[cfg(not(feature = "std"))]
        {
            self.discard_queued();
            self.discard_jobs();
        }

        #[cfg(feature = "std")]
        let result = if result.is_ok() && primary.is_some() {
            Err(completion
                .failure
                .clone()
                .unwrap_or_else(|| OwnerError::Runner.observed()))
        } else {
            result
        };

        self.complete(result);
        completion.armed = false;
        #[cfg(feature = "std")]
        if let Some(payload) = primary {
            std::panic::resume_unwind(payload);
        }
    }

    fn complete<E>(&self, result: Result<(), Observed<E>>) {
        if self.result.outcome.borrow().is_some() {
            return;
        }

        #[cfg(feature = "std")]
        self.report_caught(self.jobs.stop.finish());

        // Standalone, a panic or cut that only reached the diagnostics still fails the owner.
        let result = match result {
            Ok(()) if self.jobs.completion.group.borrow().is_none() => {
                let mut diagnostics = self.jobs.completion.diagnostics.borrow_mut();
                if diagnostics.is_empty() {
                    Ok(())
                } else {
                    Err((Rc::new(OwnerError::Runner), diagnostics.remove(0)))
                }
            }
            result => result,
        };

        let result = match result {
            Ok(()) => Ok(()),
            Err((error, text)) => Err((Rc::new(error.without_data()), text)),
        };
        if self.jobs.completion.ready.borrow().is_none() {
            *self.jobs.completion.ready.borrow_mut() = Some(result.clone());
        }
        *self.result.outcome.borrow_mut() = Some(result);

        self.notify(&[&|| self.jobs.wake(&self.jobs.completion.changed)]);
    }
}

impl<S, E> Drop for CompletionGuard<'_, S, E> {
    fn drop(&mut self) {
        if self.armed {
            self.inner.complete(Err(self
                .failure
                .take()
                .unwrap_or_else(|| OwnerError::Runner.observed())));
        }
    }
}

// A stop callback of this owner that ran or got dropped off its close panicked in the meantime,
// it's reported like one the close ran.
#[cfg(feature = "std")]
impl<S> Drop for Entered<'_, S> {
    fn drop(&mut self) {
        crate::stopping::leave(self.previous.take());
        self.inner.report_caught(self.inner.jobs.stop.take_caught());
    }
}

impl Completed {
    /// A call that will never answer stays pending, like a call into a closed native main.
    /// Inside a runner's own answer the turn sees it, a leaked sibling panics once its runner
    /// closed.
    pub fn lost<T>(&self, dead: &mut Dead, cx: &mut core::task::Context<'_>) -> Poll<T> {
        #[cfg(aktor_shared_group)]
        {
            self.with_runner(|runner| dead.pending_in_group(cx, runner))
        }
        #[cfg(not(aktor_shared_group))]
        {
            dead.pending(cx)
        }
    }

    /// A reply still on its way. Once its runner closed, a leaked sibling's wait turns into
    /// `lost`.
    #[cfg(aktor_shared_group)]
    pub fn waiting<T>(&self, dead: &mut Dead, cx: &mut core::task::Context<'_>) -> Poll<T> {
        self.with_runner(|runner| dead.waiting_in_group(cx, runner))
    }

    #[cfg(aktor_browser_local)]
    pub fn runner_closing(&self) -> bool {
        self.with_runner(|runner| runner.is_some_and(|(group, _)| group.is_stopping()))
    }

    /// The runner this actor runs in, `None` for a main actor. Borrowed, a pending call asks on
    /// every poll.
    #[cfg(aktor_shared_group)]
    fn with_runner<T>(&self, look: impl FnOnce(Option<(&crate::AktorKillSwitch, &str)>) -> T) -> T {
        let group = self.group.borrow();
        let runner = match group.as_ref() {
            #[cfg(any(
                all(any(feature = "tokio", feature = "bevy"), not(target_family = "wasm")),
                aktor_browser_local
            ))]
            Some((name, _, StopSignal::Native(group))) => {
                group.is_runner().then_some((group, &**name))
            }
            Some((_, _, StopSignal::Local(_))) | None => None,
        };

        look(runner)
    }

    pub fn set_group(
        &self,
        name: impl Into<Rc<str>>,
        kind: crate::AktorExecution,
        group: StopSignal,
    ) {
        *self.group.borrow_mut() = Some((name.into(), kind, group));
    }

    /// Records the failure, and `in_report` runs under the lock the report freezes with only when
    /// the failure lands in it. Only a native group has that lock, everywhere else it always runs.
    #[cfg(aktor_browser_local)]
    pub fn record_keeping<R>(
        &self,
        error: ErTree<crate::AktorPhase>,
        in_report: impl FnOnce() -> R,
    ) -> (crate::Delivery, Option<R>) {
        let group = self.group.borrow().clone();
        let Some((name, kind, StopSignal::Native(kill))) = group else {
            return (self.record_cause(error), Some(in_report()));
        };

        let startup = self.ready.borrow().is_none();
        let source = crate::AktorFailureSource::Actor {
            name: name.as_ref().into(),
            kind,
            phase: error.top.clone(),
            id: (),
        };
        let failure = crate::AktorFailureInput {
            source,
            cause: crate::types::Recorded::owner(error),
        };
        kill.record_keeping(failure, startup, None, |_| {}, in_report)
    }

    /// A job cut only its receipt hears about. Standalone there's no report to hold it, so it
    /// stays with the completion too, and a dropped receipt can't hide it.
    pub fn record_background(&self, error: ErTree<crate::AktorPhase>) -> crate::Delivery {
        if self.group.borrow().is_some() {
            return self.record_cause(error);
        }

        let failure: OwnerFailure = er_new!(OwnerError::<()>::Runner, error).into();
        self.diagnostics.borrow_mut().push(failure.clone());
        let id = crate::FailureId::next(
            #[cfg(aktor_host_producer)]
            self.producer,
        );
        crate::Delivery::new(id, crate::types::Recorded::Local(failure))
    }

    pub fn record_cause(&self, error: ErTree<crate::AktorPhase>) -> crate::Delivery {
        self.record(error.top.clone(), crate::types::Recorded::owner(error))
    }

    fn record(&self, phase: crate::AktorPhase, cause: crate::types::Recorded) -> crate::Delivery {
        let Some((name, kind, group)) = self.group.borrow().clone() else {
            let id = crate::FailureId::next(
                #[cfg(aktor_host_producer)]
                self.producer,
            );
            return crate::Delivery::new(id, cause);
        };

        let startup = self.ready.borrow().is_none();
        let source = crate::AktorFailureSource::Actor {
            name: name.as_ref().into(),
            kind,
            phase,
            id: (),
        };
        let failure = crate::AktorFailureInput { source, cause };
        group.record(failure, startup)
    }
}
