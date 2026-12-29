use super::super::*;
#[cfg(any(aktor_threads, feature = "bevy"))]
use crate::AktorIfItEnds;
use crate::{
    Recorded, below,
    report::{PushesNeverRan, RuntimeDroppedActor, Stored, Told},
    types::JobRules,
};
#[cfg(feature = "std")]
use crate::{
    local::panic::capture_each,
    panic::{dispose_with, panics_in},
    waker::wake_all,
};

impl Shared {
    pub fn hold(&self) {
        self.handles.set(self.handles.get() + 1);
    }

    pub fn release(&self) {
        let handles = self.handles.get() - 1;
        self.handles.set(handles);

        if handles == 0 {
            self.close();
        }
    }

    pub fn cut_off(&self) {
        self.completion.cut.set(true);
        self.close();
    }

    pub fn is_cut(&self) -> bool {
        self.completion.cut.get()
    }

    pub fn init_evidence(&self, init: crate::InitState) {
        self.completion.init.set(init);
        if let Some((_, _, group)) = self.completion.group.borrow().as_ref() {
            group.init_evidence(init);
        }
    }

    pub fn close(&self) {
        #[cfg(feature = "std")]
        let Some(waiting) = self.stop.flag.close() else {
            return;
        };
        #[cfg(not(feature = "std"))]
        if !self.open.replace(false) {
            return;
        }

        self.completion.jobs.stop();
        #[cfg(any(aktor_task, aktor_browser_local))]
        if let Some((_, _, StopSignal::Native(kill))) = self.completion.group.borrow().as_ref() {
            kill.mark_actor_stopping();
        }

        #[cfg(aktor_cross_core)]
        if let Some(inbox) = &self.cross_core {
            inbox.close();
        }

        #[cfg(feature = "std")]
        {
            let callbacks = core::iter::from_fn(|| self.stop.flag.next_callback());
            let first = capture_each(
                callbacks,
                |run| run(),
                |payload| self.save_panic(crate::AktorPhase::Background, payload),
            );
            wake_all(waiting, |payload| self.caught(payload));

            let caught = self.stop.take_caught();
            self.report_caught(first.into_iter().chain(caught));
        }

        self.wake_owner();
        self.wake(&self.closed);
        self.wake_sessions();
    }

    #[cold]
    pub fn caught(&self, payload: Payload) {
        self.completion.caught(payload);
    }

    pub fn wake_one(&self, waker: StoredWaker) {
        waker.wake(|payload| self.caught(payload));
    }

    #[cfg(feature = "std")]
    fn report_caught(&self, caught: impl IntoIterator<Item = Payload>) {
        for payload in caught {
            self.save_panic(crate::AktorPhase::Background, &payload);
            self.dispose_panic(payload);
        }
    }

    pub fn enter<T>(self: &Rc<Self>, poll: impl FnOnce() -> T) -> T {
        #[cfg(feature = "std")]
        let _entered = Entered {
            shared: self,
            previous: crate::stopping::swap(Some(self.clone())),
        };

        poll()
    }

    pub fn set_group(
        &self,
        name: impl Into<Rc<str>>,
        kind: crate::AktorExecution,
        group: StopSignal,
    ) {
        let name = name.into();

        #[cfg(feature = "std")]
        self.stop.set_owner(String::from(&*name), kind);
        *self.completion.group.borrow_mut() = Some((name, kind, group));
    }

    fn wake_sessions(&self) {
        for callback in self.sessions.active() {
            #[cfg(feature = "std")]
            if let Err(payload) = crate::panic::catch(|| callback()) {
                self.caught(payload);
            }
            #[cfg(not(feature = "std"))]
            callback();
        }
    }

    pub fn wake_owner(&self) {
        if let Some(wake) = self.owner_waker.take() {
            wake.wake_by_ref(|payload| self.caught(payload));
        }
    }

    pub(in crate::local) fn lost(&self, id: Option<crate::FailureId>) {
        if id.is_some() {
            self.completion.lost.set(true);
            #[cfg(aktor_cross_core)]
            if let Some(inbox) = &self.cross_core {
                inbox.lost();
            }
        }
    }

    pub(in crate::local) fn cancelled(&self) {
        self.jobs_closed.set(true);
        if !self.completion.lost.get() {
            #[cfg(any(aktor_task, aktor_browser_local))]
            if !self.is_cut() && self.dropped_while_closing() {
                let dropped = er_new!(crate::AktorPhase::Runner, RuntimeDroppedActor);
                return self.lost(Some(self.completion.record_cause(dropped).0));
            }

            let (error, report) = OwnerError::Cancelled.observed();
            self.lost(self.fail(&error, &report));
        }
    }

    #[cfg(any(aktor_task, aktor_browser_local))]
    fn dropped_while_closing(&self) -> bool {
        match &*self.completion.group.borrow() {
            Some((_, _, StopSignal::Native(group))) => group.is_stopping(),
            Some((_, _, StopSignal::Local(_))) | None => false,
        }
    }

    pub fn fail(&self, error: &OwnerError, report: &OwnerFailure) -> Option<crate::FailureId> {
        use crate::AktorPhase;
        let phase = match error {
            OwnerError::SetupDiagnostic { id } | OwnerError::CleanupFailure { id } => {
                return Some(*id);
            }
            #[cfg(feature = "std")]
            OwnerError::SetupPanic => return None,
            OwnerError::Cleanup => AktorPhase::End,
            OwnerError::Runner => AktorPhase::Runner,
            OwnerError::Cancelled => {
                if let Some((_, _, group)) = self.completion.group.borrow().as_ref()
                    && group.is_stopping()
                {
                    return group.driver_failure();
                }
                let dropped = er_new!(AktorPhase::Runner, RuntimeDroppedActor);
                return Some(self.completion.record_cause(dropped).0);
            }
        };

        Some(self.completion.record(phase, report.clone()).0)
    }

    pub fn discard_queued(&self) {
        #[cfg(aktor_cross_core)]
        if let Some(inbox) = &self.cross_core {
            self.discard_calls(inbox.take_calls(), |call| call.operation);
            self.report_lost_inputs(inbox.take_lost_inputs());
            return;
        }

        let calls = self.queue.borrow_mut().take();
        self.discard_calls(calls, |call| call.operation);
    }

    fn discard_calls<M>(&self, calls: Calls<M>, operation: impl Fn(&M) -> AktorOperation) {
        if let Some(lost) = PushesNeverRan::of(calls.pushes().map(operation)) {
            let lost = er_new!(crate::AktorPhase::Runner, lost);
            if self.completion.lost.get() {
                self.completion
                    .record_error(lost, Some(crate::Uncounted::BehindAnother));
            } else {
                self.completion.report_failure(lost);
            }
        }

        #[cfg(feature = "std")]
        if let Some(payload) = panic::discard(calls.into_messages(), |payload| {
            self.save_panic(crate::AktorPhase::Drop, payload)
        }) {
            crate::panic::resume(payload);
        }
        #[cfg(not(feature = "std"))]
        calls.into_messages().for_each(drop);
    }

    pub fn finish(&self, result: Result<(), Observed>) {
        self.close();

        if self.completion.result.get().is_some() {
            return;
        }

        let mut completion = CompletionGuard {
            inner: self,
            failure: result.as_ref().err().cloned(),
            armed: true,
        };

        #[cfg(feature = "std")]
        let mut primary = None;
        #[cfg(feature = "std")]
        for discard in [Self::discard_queued, Self::discard_jobs] {
            if let Err(payload) = crate::panic::catch(|| discard(self)) {
                match primary {
                    Some(_) => {
                        self.save_panic(crate::AktorPhase::Drop, &payload);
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
            Err(OwnerError::Runner.observed())
        } else {
            result
        };

        self.complete(result);
        completion.armed = false;
        #[cfg(feature = "std")]
        if let Some(payload) = primary {
            crate::panic::resume(payload);
        }
    }

    fn complete(&self, result: Result<(), Observed>) {
        if self.completion.result.get().is_some() {
            return;
        }

        #[cfg(feature = "std")]
        self.report_caught(self.stop.finish());

        let result = match result {
            Ok(()) if self.completion.group.borrow().is_none() => {
                let mut diagnostics = self.completion.diagnostics.borrow_mut();
                if diagnostics.is_empty() {
                    Ok(())
                } else {
                    Err((OwnerError::Runner, diagnostics.remove(0)))
                }
            }
            result => result,
        };

        let result = self.completion.result.get_or_init(|| result);
        if self.completion.ready.get().is_none() {
            self.completion.ready.set(Some(result.is_ok()));
        }

        #[cfg(aktor_cross_core)]
        if let Some(inbox) = &self.cross_core {
            let published = match result {
                Err((_, report)) => Err(report.clone()),
                Ok(()) => Ok(()),
            };
            let diagnostics = self.completion.diagnostics.borrow().clone();
            let stopped = self.completion.stopped.get() || self.is_cut();
            let (inputs, drops) = inbox.complete(published, stopped, diagnostics);

            self.report_lost_inputs(inputs);
            for error in drops {
                self.completion.record(crate::AktorPhase::Drop, error);
            }
        }

        self.wake(&self.completion.changed);
        self.wake_sessions();
    }
}

impl Drop for CompletionGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.inner.complete(Err(self
                .failure
                .take()
                .unwrap_or_else(|| OwnerError::Runner.observed())));
        }
    }
}

#[cfg(feature = "std")]
impl Drop for Entered<'_> {
    fn drop(&mut self) {
        drop(crate::stopping::swap(self.previous.take()));
        self.shared.report_caught(self.shared.stop.take_caught());
    }
}

impl Keep {
    pub fn new(shared: &Rc<Shared>) -> Self {
        shared.hold();
        Self(shared.clone())
    }
}
impl core::ops::Deref for Keep {
    type Target = Shared;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}
impl Drop for Keep {
    fn drop(&mut self) {
        self.0.release();
    }
}

impl Completion {
    pub fn asked_to_stop(&self) -> bool {
        let group = self.group.borrow();
        group
            .as_ref()
            .is_some_and(|(_, _, group)| group.asked_to_stop())
    }

    pub fn is_closing(&self) -> bool {
        let group = self.group.borrow();
        group
            .as_ref()
            .is_some_and(|(_, _, group)| group.is_closing())
    }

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

    #[cfg(aktor_shared_group)]
    pub fn runner_closed(&self, dead: &mut Dead, cx: &mut core::task::Context<'_>) -> bool {
        self.with_runner(|runner| runner.is_some_and(|(group, _)| dead.runner_closed(cx, group)))
    }

    #[cfg(aktor_browser_local)]
    pub fn runner_closing(&self) -> bool {
        self.with_runner(|runner| runner.is_some_and(|(group, _)| group.is_stopping()))
    }

    #[cfg(aktor_shared_group)]
    fn with_runner<T>(&self, run: impl FnOnce(Option<(&crate::AktorKillSwitch, &str)>) -> T) -> T {
        if !self.runner.get() {
            return run(None);
        }

        let group = self.group.borrow();
        let runner = match group.as_ref() {
            #[cfg(any(aktor_task, aktor_browser_local))]
            Some((name, _, StopSignal::Native(group))) => Some((group, &**name)),
            Some((_, _, StopSignal::Local(_))) | None => None,
        };

        run(runner)
    }

    pub fn refused(&self, caller: &'static core::panic::Location<'static>) {
        let failure = er_new!(
            crate::AktorPhase::Background,
            crate::report::JobGone::Refused
        );
        self.record_background(failure.er_at(caller));
    }

    #[cold]
    pub fn caught(&self, payload: Payload) {
        #[cfg(feature = "std")]
        {
            let record = |payload: &_| {
                self.record_background(er_new!(crate::AktorPhase::Drop, panics_in(payload)));
            };

            record(&payload);
            dispose_with(payload, record);
        }
        #[cfg(not(feature = "std"))]
        let () = payload;
    }

    pub fn record_background(&self, error: ErTree<crate::AktorPhase>) -> crate::Delivery {
        if self.group.borrow().is_some() {
            return self.record_cause(error);
        }

        let failure: OwnerFailure = er_new!(OwnerError::Runner, error).into();
        self.diagnostics.borrow_mut().push(failure.clone());
        let id = crate::FailureId::next(self.producer);
        crate::Delivery::new(id, failure)
    }

    pub fn record_cause(&self, error: ErTree<crate::AktorPhase>) -> crate::Delivery {
        self.record_error(error, None)
    }

    pub fn job_returned(
        &self,
        rules: JobRules,
        only_stops: bool,
        error: ErTree<crate::AktorPhase>,
    ) -> Told {
        let uncounted =
            crate::Uncounted::passed_on(rules.at_stop, only_stops, || self.asked_to_stop());
        if uncounted.is_some() {
            return Told::Recorded(self.record_error(error, uncounted));
        }

        self.job_failed(rules, error)
    }

    pub fn job_failed(&self, rules: JobRules, error: ErTree<crate::AktorPhase>) -> Told {
        let error = error.er_at(rules.caller);
        let Some((name, kind, group)) = self.group.borrow().clone() else {
            return Told::Recorded(self.record_background(error));
        };

        let failure = Self::actor_failure(&name, kind, error);

        if rules.failure_counts(group.is_closing()) {
            let starting = self.ready.get().is_none();
            return Told::Recorded(match starting {
                true => group.record(failure, true),
                false => group.job_failed(failure),
            });
        }

        Told::unread(name.as_ref().into(), rules.caller, failure)
    }

    pub fn job_report(&self, rules: JobRules, why: crate::quit::AktorStop) -> String {
        let error = er_new!(crate::AktorPhase::Background, why).er_at(rules.caller);
        let snapshot = match self.group.borrow().as_ref() {
            Some((name, kind, _)) => Self::actor_failure(name, *kind, error).tree.er_snapshot(),
            None => error.er_snapshot(),
        };

        crate::report::text(snapshot)
    }

    #[cfg(any(aktor_threads, feature = "bevy"))]
    pub fn job_done(&self, rules: JobRules) {
        let Some((_, _, group)) = self.group.borrow().clone() else {
            return;
        };
        if group.is_closing() {
            return;
        }

        match rules.if_it_ends {
            AktorIfItEnds::OwnerGoesOn => {}
            AktorIfItEnds::OwnerCloses => group.retire(),
            AktorIfItEnds::OwnerFails => {
                let ended = er_new!(crate::AktorPhase::Background, crate::report::NOBODY_STOPPED);
                self.job_failed(rules, ended);
            }
        }
    }

    pub fn tell_app(&self, told: Told) {
        let Told::Unread { failure, report } = told else {
            return;
        };

        let group = self.group.borrow().clone();
        if let Some((_, _, group)) = group {
            group.report_failure((failure, report));
        }
    }

    pub fn record_error(
        &self,
        error: ErTree<crate::AktorPhase>,
        uncounted: Option<crate::Uncounted>,
    ) -> crate::Delivery {
        let group = self.group.borrow().clone();
        if let Some((name, kind, group)) = group {
            let startup = self.ready.get().is_none();
            let mut failure = Self::actor_failure(&name, kind, error);
            failure.uncounted = uncounted;
            return group.record(failure, startup);
        }

        let id = crate::FailureId::next(self.producer);
        crate::Delivery::new(id, Stored::from(error))
    }

    fn report_failure(&self, error: ErTree<crate::AktorPhase>) {
        let Some((name, kind, group)) = self.group.borrow().clone() else {
            return;
        };

        let failure = Self::actor_failure(&name, kind, error);
        let report = crate::report::text(failure.tree.er_snapshot());
        let what = crate::AktorWhat::Actor;
        let name = String::from(&*name);
        let failure = crate::AktorFailure::new(name, what, None, failure.verdict());
        group.report_failure((failure, report));
    }

    fn actor_failure(
        name: &str,
        kind: crate::AktorExecution,
        error: ErTree<crate::AktorPhase>,
    ) -> crate::AktorFailureInput {
        crate::AktorFailureInput::from_tree(ErTree {
            top: crate::AktorFailureSource::actor((), name, kind, error.top),
            src_location: error.src_location,
            sub: error.sub,
        })
    }

    pub fn record(
        &self,
        phase: crate::AktorPhase,
        cause: impl Recorded + 'static,
    ) -> crate::Delivery {
        let Some((name, kind, group)) = self.group.borrow().clone() else {
            let id = crate::FailureId::next(self.producer);
            return crate::Delivery::new(id, cause);
        };

        let startup = self.ready.get().is_none();
        let source = crate::AktorFailureSource::Actor {
            name: name.as_ref().into(),
            kind,
            phase,
            id: (),
        };
        let failure = crate::AktorFailureInput::from_tree(below(source, &cause));
        group.record(failure, startup)
    }
}

impl Completion {
    fn name(&self) -> Rc<str> {
        let group = self.group.borrow();
        let name = group.as_ref().map(|(name, ..)| name.clone());

        name.unwrap_or_default()
    }
}
shows! {
    [S, Role, Member] AktorLocal<S, Role, Member> (actor => name: actor.inner.completion.name());
}
