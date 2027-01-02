use super::*;
#[cfg(feature = "std")]
use crate::panic::{dispose_with, panics_in};

impl Tasks {
    pub fn push(&self, task: Task) {
        self.entries.borrow_mut().push(task);
    }

    pub fn is_empty(&self) -> bool {
        self.entries.borrow().is_empty()
    }

    pub fn running(&self, running: &mut Vec<AktorRunning>) {
        running.extend(
            self.entries
                .borrow()
                .iter()
                .filter_map(|task| task.state.running()),
        );
    }

    pub fn cancel(&self) {
        self.closed.set(true);
        let tasks = self.entries.take();
        for task in tasks {
            task.cancel();
        }
    }

    pub fn poll(&self, cx: &mut Context<'_>, expired: impl Fn() -> bool) {
        let count = self.entries.borrow().len();
        for index in 0..count {
            let state = self.entries.borrow()[index].state.clone();
            if state.owner.is_stopping() {
                state.request_stop();
            }
            if expired() {
                break;
            }

            let mut body = self.entries.borrow_mut()[index]
                .body
                .take()
                .unwrap_or_else(|| consumed());
            if body.step(&state, Some(cx)).is_pending() {
                self.entries.borrow_mut()[index].body = Some(body);
            }
        }

        let mut tasks = self.entries.borrow_mut();
        tasks.retain(|task| task.body.is_some());
        crate::room::trim(&mut tasks);
    }
}

impl Task {
    pub fn required(&self) -> bool {
        matches!(
            self.state.rules.at_stop,
            AktorAtStop::MustStart | AktorAtStop::MustFinish
        )
    }

    pub fn cancel(self) {
        self.state.request_stop();
        if let Some(mut body) = self.body {
            let _ = body.step(&self.state, None);
        }
    }
}

impl State {
    fn source(&self, at: AktorAt) -> AktorFailureSource<()> {
        AktorFailureSource::Task {
            name: self.name.clone(),
            kind: self.kind,
            at,
        }
    }

    fn failure(&self, tree: ErTree<AktorFailureSource<()>>) -> AktorFailureInput {
        AktorFailureInput::from_tree(tree.er_at(self.rules.caller))
    }

    fn notification(&self, failure: AktorFailureInput) -> Option<Notification> {
        let closing = self.owner.is_stopping();
        let stopped = self.stopping.get().is_some();
        let counts = (self.rules.failure_stops_owner() && (closing || !stopped))
            || (closing && self.rules.at_stop == AktorAtStop::MustFinish)
            || failure.tree.er_contains::<report::JobCut>();
        if counts {
            self.owner.job_failed(failure);
            return None;
        }
        if failure.uncounted.is_some() {
            return None;
        }

        let error = AktorFailure::new(
            self.name.clone(),
            AktorWhat::Task,
            Some(self.rules.caller),
            failure.verdict(),
        );
        Some((error, report::text(failure.tree.er_snapshot())))
    }

    pub fn panic(&self, at: AktorAt, error: Vec<report::Panicked>) {
        let failure = self.failure(er_new!(self.source(at), error));
        if let Some(error) = self.notification(failure) {
            self.owner.report_failure(error);
        }
    }

    fn success(&self) {
        if self.stopping.get().is_some() || self.owner.is_stopping() {
            return;
        }
        match self.rules.if_it_ends {
            AktorIfItEnds::OwnerGoesOn => {}
            AktorIfItEnds::OwnerCloses => self.owner.task_ended(&self.name),
            AktorIfItEnds::OwnerFails => {
                self.owner.job_failed(self.failure(er_new!(
                    self.source(AktorAt::Body),
                    "work ended without a stop request"
                )));
            }
        }
    }
}

impl<T, E> Body for Running<T, E> {
    fn step(&mut self, state: &State, cx: Option<&mut Context<'_>>) -> Poll<()> {
        let started = state.at.get() == AktorAt::Body;
        let stopping = state.stopping.get().is_some();
        let required = match state.rules.at_stop {
            AktorAtStop::CanBeCut | AktorAtStop::CantStop => false,
            AktorAtStop::MustStart => !started,
            AktorAtStop::MustFinish => true,
        };
        let mut failure = None;
        let mut result = None;
        if let Some(cx) = cx
            && (started || !stopping || required)
        {
            let expired = state.expired(cx);
            let cut = stopping && (state.rules.at_stop != AktorAtStop::MustFinish || expired);
            state.at.set(AktorAt::Body);
            let future = self.future.as_mut().unwrap_or_else(|| consumed());
            let poll = || {
                #[cfg(feature = "std")]
                return stop::enter(stopping, cut, || {
                    crate::turn::poll_turn(cx, Pin::new(future), &mut self.turn, || stopping)
                });
                #[cfg(not(feature = "std"))]
                super::super::turn::poll_task(cx, future.as_mut(), stopping, cut)
            };

            match capture(poll, |_, error| {
                failure = Some(state.failure(er_new!(state.source(AktorAt::Body), error)))
            }) {
                Some(Poll::Pending) if !cut => return Poll::Pending,
                Some(Poll::Ready(Some(output))) => result = Some(output),
                Some(Poll::Ready(None)) if state.rules.at_stop == AktorAtStop::MustFinish => {
                    failure = Some(state.failure(er_new!(
                        state.source(AktorAt::Body),
                        report::DEPENDENCY_STOPPED
                    )));
                }
                Some(Poll::Pending | Poll::Ready(None)) | None => {}
            }
        }

        let ran = state.at.replace(AktorAt::Drop) == AktorAt::Body;
        contain(
            || drop(self.future.take()),
            |error| {
                if failure.is_some() || result.is_some() {
                    state.panic(AktorAt::Drop, error);
                } else {
                    failure = Some(state.failure(er_new!(state.source(AktorAt::Drop), error)));
                }
            },
        );

        self.finish(state, ran, result, failure);
        Poll::Ready(())
    }
}

impl<T, E> Running<T, E> {
    fn finish(
        &mut self,
        state: &State,
        ran: bool,
        result: Option<Result<T, ReturnedErr<E>>>,
        mut failure: Option<AktorFailureInput>,
    ) {
        let went = match result {
            Some(Ok(value)) => {
                state.success();
                AktorWent::Done(value)
            }
            Some(Err(error)) => {
                let rules = state.rules;
                let tree = state
                    .source(AktorAt::Body)
                    .er_save("error from the thread or task", error.report.clone())
                    .er_add(DidntFinish::of(rules.at_stop, error.only_stops));
                let mut input = state.failure(tree);
                input.known = Some(Box::new(AktorHow::Failed.into()));
                input.uncounted =
                    crate::Uncounted::passed_on(rules.at_stop, error.only_stops, || {
                        if state.owner.is_stopping() {
                            state.owner.asked_to_stop()
                        } else {
                            state.stopping.get().is_some()
                        }
                    });
                failure = Some(input);
                AktorWent::Failed(error.error, error.report.into())
            }
            None => {
                if failure.is_none()
                    && report::JobBroke::dropped(state.rules.at_stop, ran).is_some()
                {
                    let tree = if ran {
                        er_new!(state.source(AktorAt::Body), report::JobCut)
                    } else {
                        er_new!(
                            state.source(AktorAt::Start),
                            "the app closed before the task started"
                        )
                    };
                    failure = Some(state.failure(tree));
                }
                match &failure {
                    Some(error) if ran => {
                        AktorWent::Crashed(report::text(error.tree.er_snapshot()).into())
                    }
                    Some(error) => {
                        AktorWent::NeverRan(report::text(error.tree.er_snapshot()).into())
                    }
                    None => AktorWent::Stopped,
                }
            }
        };

        state.at.set(AktorAt::End);
        let unread = failure.and_then(|failure| state.notification(failure));
        let Finish(end) = self.end.take().unwrap_or_else(|| consumed());
        contain(
            || end(went, unread),
            |error| state.panic(AktorAt::End, error),
        );
        #[cfg(feature = "std")]
        for payload in state.stop.finish() {
            state.panic(AktorAt::OnStop, panics_in(&payload));
            dispose_with(payload, |payload| {
                state.panic(AktorAt::Drop, panics_in(payload))
            });
        }

        contain(
            || drop(state.deadline.take()),
            |error| state.panic(AktorAt::Drop, error),
        );
        state.done.set(true);
        state.waiting.take().wake(crate::waker::report_waker_panic);
        state.changed.notify(crate::waker::report_waker_panic);
    }
}
