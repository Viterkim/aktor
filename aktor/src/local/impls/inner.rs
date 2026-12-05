use super::super::*;

impl<S> Inner<S> {
    pub fn has_work(&self) -> bool {
        !self.queue.borrow().is_empty() || !self.services.borrow().is_empty()
    }

    pub fn cancel_service(&self, id: usize) {
        let message = self.services.borrow_mut().cancel(id);
        drop(message);
    }

    pub fn close(&self) {
        if self.open.replace(false) {
            let owner = || self.wake_owner();
            let space = || self.space.notify();
            let closed = || self.closed.notify();
            self.notify(&[&owner, &space, &closed]);
        }
    }

    fn notify(&self, actions: &[&dyn Fn()]) {
        let sessions: &dyn Fn() = &|| self.wake_sessions();
        let actions = actions.iter().copied().chain(core::iter::once(sessions));

        #[cfg(feature = "std")]
        {
            let primary = crate::local::panic::capture_each(
                actions,
                |action| action(),
                |payload| self.save_panic(crate::AktorPhase::Drop, payload),
            );

            if let Some(payload) = primary {
                // Drop impls notify too, a second panic while unwinding would abort.
                if std::thread::panicking() {
                    self.save_panic(crate::AktorPhase::Drop, &payload);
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
        if let Some(payload) = crate::local::panic::capture_each(
            callbacks,
            |callback| {
                callback();
            },
            |payload| self.save_panic(crate::AktorPhase::Drop, payload),
        ) {
            // Drop impls notify too, a second panic while unwinding would abort.
            if std::thread::panicking() {
                self.save_panic(crate::AktorPhase::Drop, &payload);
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
            self.completion.lost.set(true);
        }
    }

    pub(in crate::local) fn cancelled(&self) {
        if !self.completion.lost.get() {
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
                if let Some((_, _, group)) = self.completion.group.borrow().as_ref()
                    && group.is_stopping()
                {
                    return group.driver_failure();
                }
                AktorPhase::Runner
            }
        };

        Some(
            self.completion
                .record(phase, crate::types::Recorded::Local(report.clone()))
                .0,
        )
    }

    pub fn discard_queued(&self) {
        self.close();
        let queued = core::mem::take(&mut *self.queue.borrow_mut());
        let services = core::mem::take(&mut *self.services.borrow_mut());
        #[cfg(feature = "std")]
        let primary = crate::local::panic::discard(
            queued.into_iter().chain(services.into_messages()),
            |payload| {
                self.save_panic(crate::AktorPhase::Drop, payload);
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

impl<S, E> OwnerState<S, E> {
    pub fn finish(&self, result: Result<(), Observed<E>>) {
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

    fn complete(&self, result: Result<(), Observed<E>>) {
        if self.result.outcome.borrow().is_some() {
            return;
        }

        let diagnostic = match &result {
            Ok(()) => Ok(()),
            Err((error, text)) => Err((Rc::new(error.without_data()), text.clone())),
        };
        *self.result.outcome.borrow_mut() = Some(result);

        if self.completion.ready.borrow().is_none() {
            *self.completion.ready.borrow_mut() = Some(diagnostic);
        }

        self.notify(&[&|| self.completion.changed.notify()]);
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

impl Completed {
    /// A call that will never answer stays pending, like a call into a closed native main.
    /// Inside a runner's own answer the turn sees it, a leaked sibling panics once its runner
    /// closed.
    pub fn lost<T>(&self, dead: &mut Dead, cx: &mut core::task::Context<'_>) -> Poll<T> {
        #[cfg(aktor_shared_group)]
        {
            let runner = self.runner();
            dead.pending_in_group(cx, runner.as_ref().map(|(group, name)| (group, &**name)))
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
        let runner = self.runner();
        dead.waiting_in_group(cx, runner.as_ref().map(|(group, name)| (group, &**name)))
    }

    /// The runner this actor runs in, `None` for a main actor.
    #[cfg(aktor_shared_group)]
    fn runner(&self) -> Option<(crate::AktorKillSwitch, Rc<str>)> {
        match self.group.borrow().as_ref()? {
            #[cfg(any(
                all(any(feature = "tokio", feature = "bevy"), not(target_family = "wasm")),
                all(feature = "browser_local", target_family = "wasm")
            ))]
            (name, _, StopSignal::Native(group)) if group.is_runner() => {
                Some((group.clone(), name.clone()))
            }
            _ => None,
        }
    }

    pub fn set_group(
        &self,
        name: impl Into<Rc<str>>,
        kind: crate::AktorExecution,
        group: StopSignal,
    ) {
        *self.group.borrow_mut() = Some((name.into(), kind, group));
    }

    pub fn record_cause(&self, error: ErTree<crate::AktorPhase>) -> crate::Delivery {
        self.record(error.top.clone(), error.into())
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
