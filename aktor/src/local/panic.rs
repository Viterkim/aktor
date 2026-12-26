use super::*;
use crate::panic::{dispose_with, panics_in, poll_caught};
use core::{
    future::poll_fn,
    pin::Pin,
    task::{Context, ready},
};
use std::any::Any;

pub type Payload = Box<dyn Any + Send>;
pub type Caught = Vec<crate::report::Panicked>;

pub(crate) struct Reported(pub Payload, pub Option<crate::FailureId>);

#[derive(Er)]
struct During {
    phase: crate::AktorPhase,
}

impl Shared {
    pub(super) fn resume(&self, payload: Payload) -> ! {
        if self.completion.group.borrow().is_some() {
            crate::panic::resume(Box::new(Reported(payload, None)))
        }
        crate::panic::resume(payload)
    }

    pub fn capture<F: Future + Unpin>(
        &self,
        phase: impl Fn() -> crate::AktorPhase,
        future: F,
    ) -> impl Future<Output = F::Output> {
        let mut future = Some(future);

        poll_fn(move |cx| {
            let reported = match ready!(self.poll_captured(&phase, &mut future, cx)) {
                Ok(output) => return Poll::Ready(output),
                Err(reported) => reported,
            };

            if self.completion.group.borrow().is_some() {
                crate::panic::resume(Box::new(reported));
            }
            crate::panic::resume(reported.0)
        })
    }

    pub fn settle<'a, F: Future + 'a>(
        &'a self,
        phase: crate::AktorPhase,
        future: F,
        primary: &'a mut Option<Payload>,
    ) -> impl Future<Output = Result<F::Output, Caught>> + 'a {
        self.settle_boxed(phase, Box::pin(future), primary)
    }

    async fn settle_boxed<O>(
        &self,
        phase: crate::AktorPhase,
        future: LocalFuture<'_, O>,
        primary: &mut Option<Payload>,
    ) -> Result<O, Caught> {
        match self.capture_result(|| phase.clone(), future).await {
            Ok(value) => Ok(value),
            Err(Reported(payload, _)) => {
                let error = panics_in(&payload);

                if primary.is_none() {
                    *primary = Some(payload);
                } else {
                    self.dispose_panic(payload);
                }

                Err(error)
            }
        }
    }

    pub fn capture_result<F: Future + Unpin>(
        &self,
        phase: impl Fn() -> crate::AktorPhase,
        future: F,
    ) -> impl Future<Output = Result<F::Output, Reported>> {
        let mut future = Some(future);
        poll_fn(move |cx| self.poll_captured(&phase, &mut future, cx))
    }

    fn poll_captured<F: Future + Unpin>(
        &self,
        phase: &dyn Fn() -> crate::AktorPhase,
        future: &mut Option<F>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<F::Output, Reported>> {
        let mut id = None;
        let mut report = |dropped, payload: &Payload, secondary| {
            if payload.is::<Reported>() {
                return;
            }

            let recorded = self.report_panic(
                if dropped {
                    crate::AktorPhase::Drop
                } else {
                    phase()
                },
                payload,
                secondary,
            );
            if secondary {
                return;
            }

            if matches!(
                phase(),
                crate::AktorPhase::Start
                    | crate::AktorPhase::Runner
                    | crate::AktorPhase::Turn
                    | crate::AktorPhase::Call { .. }
                    | crate::AktorPhase::Interval
            ) {
                self.lost(recorded);
            }
            id = recorded;
        };

        let result = ready!(poll_pinned(future, cx, &mut report));
        Poll::Ready(
            result.map_err(|payload| match payload.downcast::<Reported>() {
                Ok(reported) => *reported,
                Err(original) => Reported(original, id),
            }),
        )
    }

    pub(super) fn dispose_panic(&self, payload: Payload) {
        dispose_with(payload, |payload| {
            self.report_panic(crate::AktorPhase::Drop, payload, true);
        });
    }

    pub(super) fn report_panic(
        &self,
        phase: crate::AktorPhase,
        payload: &Payload,
        secondary: bool,
    ) -> Option<crate::FailureId> {
        if !secondary || self.completion.group.borrow().is_some() {
            return Some(
                self.completion
                    .record_cause(er_new!(phase, panics_in(payload)))
                    .0,
            );
        }
        self.save_panic(phase, payload);
        None
    }

    pub(super) fn save_panic(&self, phase: crate::AktorPhase, payload: &Payload) {
        if self.completion.group.borrow().is_some() {
            self.completion
                .record_cause(er_new!(phase, panics_in(payload)));
            return;
        }
        let diagnostic = er_new!(
            OwnerError::Runner,
            During::new(phase).er_add(panics_in(payload))
        )
        .into();
        self.completion.diagnostics.borrow_mut().push(diagnostic);
    }
}

pub(crate) fn catch_pinned<F: Future + Unpin>(
    future: F,
    mut report: impl FnMut(bool, &Payload, bool),
) -> impl Future<Output = Result<F::Output, Payload>> {
    let mut future = Some(future);
    poll_fn(move |cx| poll_pinned(&mut future, cx, &mut report))
}

// Don't make this an async fn, then every step keeps its own copy of the future.
fn poll_pinned<F: Future + Unpin>(
    future: &mut Option<F>,
    cx: &mut Context<'_>,
    report: &mut dyn FnMut(bool, &Payload, bool),
) -> Poll<Result<F::Output, Payload>> {
    let Some(running) = future else {
        crate::message::consumed();
    };
    let result = ready!(poll_caught(Pin::new(running), cx));

    if let Err(payload) = &result {
        report(false, payload, false);
    }

    let discarded = crate::panic::catch(|| drop(future.take()));

    if let (Ok(_), Err(payload)) = (&result, &discarded) {
        report(true, payload, false);
    }
    let mut secondary = |payload| {
        report(true, &payload, true);
        dispose_with(payload, |nested| report(true, nested, true));
    };

    Poll::Ready(match (result, discarded) {
        (Ok(output), Ok(())) => Ok(output),
        (Err(payload), discarded) => {
            if let Err(dropped) = discarded {
                secondary(dropped);
            }

            Err(payload)
        }
        (Ok(output), Err(payload)) => {
            if let Err(dropped) = crate::panic::catch(|| drop(output)) {
                secondary(dropped);
            }

            Err(payload)
        }
    })
}

pub fn discard<T>(
    values: impl IntoIterator<Item = T>,
    secondary: impl FnMut(&Box<dyn Any + Send>),
) -> Option<Box<dyn Any + Send>> {
    capture_each(values, drop, secondary)
}

pub fn capture_each<T>(
    values: impl IntoIterator<Item = T>,
    mut action: impl FnMut(T),
    mut secondary: impl FnMut(&Box<dyn Any + Send>),
) -> Option<Box<dyn Any + Send>> {
    let mut primary = None;

    for value in values {
        if let Err(payload) = crate::panic::catch(|| action(value)) {
            if primary.is_none() {
                primary = Some(payload);
            } else {
                secondary(&payload);
                dispose_with(payload, &mut secondary);
            }
        }
    }

    primary
}

pub fn run_each<T>(
    values: impl IntoIterator<Item = T>,
    action: impl FnMut(T),
    mut record: impl FnMut(&Payload),
) {
    if let Some(payload) = capture_each(values, action, &mut record) {
        // This can run while we unwind already, and a second panic would abort.
        if std::thread::panicking() {
            record(&payload);
            dispose_with(payload, record);
        } else {
            crate::panic::resume(payload);
        }
    }
}

pub fn discard_hooks(
    hooks: super::hooks::CallHooks<dyn Any>,
    mut secondary: impl FnMut(&Box<dyn Any + Send>),
) -> Option<Box<dyn Any + Send>> {
    let mut primary = discard([hooks.before_each, hooks.after_each], &mut secondary);

    let intervals = match hooks.intervals {
        hooks::Intervals::Tasks(tasks) => discard(tasks, &mut secondary),
        #[cfg(aktor_cross_core)]
        hooks::Intervals::OnOwner(timers) => discard(timers, &mut secondary),
    };
    if let Some(payload) = intervals {
        if primary.is_none() {
            primary = Some(payload);
        } else {
            secondary(&payload);
            dispose_with(payload, &mut secondary);
        }
    }

    primary
}
