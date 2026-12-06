use super::*;
use crate::{
    panic::{dispose_with, panic_tree},
    report::PanicErr,
};
use core::{future::poll_fn, pin::Pin, task::Poll};
use std::{
    any::Any,
    panic::{self, AssertUnwindSafe},
};

pub type Payload = Box<dyn Any + Send>;

pub(crate) struct Reported(pub Payload, pub Option<crate::FailureId>);

#[derive(Er)]
struct During {
    phase: crate::AktorPhase,
}

// Cross core owners rethrow the panic they started with, not aktor's reported wrapper.
#[cfg(aktor_cross_core)]
pub(crate) async fn original<F: Future>(future: F) -> F::Output {
    let mut future = core::pin::pin!(future);
    let result =
        poll_fn(
            |cx| match panic::catch_unwind(AssertUnwindSafe(|| future.as_mut().poll(cx))) {
                Ok(poll) => poll.map(Ok),
                Err(payload) => Poll::Ready(Err(payload)),
            },
        )
        .await;

    match result {
        Ok(result) => result,
        Err(payload) => match payload.downcast::<Reported>() {
            Ok(reported) => panic::resume_unwind(reported.0),
            Err(payload) => panic::resume_unwind(payload),
        },
    }
}

impl<S> Inner<S> {
    pub(super) fn resume(&self, payload: Payload) -> ! {
        if self.jobs.completion.group.borrow().is_some() {
            panic::resume_unwind(Box::new(Reported(payload, None)))
        }
        panic::resume_unwind(payload)
    }

    pub async fn settle<F: Future>(
        &self,
        phase: crate::AktorPhase,
        future: F,
        primary: &mut Option<Box<dyn Any + Send>>,
    ) -> Result<F::Output, ErTree<PanicErr>> {
        match self
            .capture_result(|| phase.clone(), Box::pin(future))
            .await
        {
            Ok(value) => Ok(value),
            Err(Reported(payload, _)) => {
                let error = panic_tree(&payload);

                if primary.is_none() {
                    *primary = Some(payload);
                } else {
                    self.dispose_panic(payload);
                }

                Err(error)
            }
        }
    }

    pub async fn capture<F: Future + ?Sized>(
        &self,
        phase: impl Fn() -> crate::AktorPhase,
        future: Pin<Box<F>>,
    ) -> F::Output {
        match self.capture_result(phase, future).await {
            Ok(output) => output,
            Err(reported) if self.jobs.completion.group.borrow().is_some() => {
                panic::resume_unwind(Box::new(reported))
            }
            Err(reported) => panic::resume_unwind(reported.0),
        }
    }

    pub async fn capture_result<F: Future + ?Sized>(
        &self,
        phase: impl Fn() -> crate::AktorPhase,
        future: Pin<Box<F>>,
    ) -> Result<F::Output, Reported> {
        let id = Cell::new(None);
        match catch_pinned(future, |dropped, payload, secondary| {
            if !payload.is::<Reported>() {
                let recorded = self.report_panic(
                    if dropped {
                        crate::AktorPhase::Drop
                    } else {
                        phase()
                    },
                    payload,
                    secondary,
                );
                if !secondary {
                    if matches!(
                        phase(),
                        crate::AktorPhase::Start
                            | crate::AktorPhase::Runner
                            | crate::AktorPhase::Call { .. }
                            | crate::AktorPhase::Interval
                    ) {
                        self.lost(recorded);
                    }
                    id.set(recorded);
                }
            }
        })
        .await
        {
            Ok(output) => Ok(output),
            Err(payload) => match payload.downcast::<Reported>() {
                Ok(reported) => Err(*reported),
                Err(original) => Err(Reported(original, id.get())),
            },
        }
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
        if !secondary || self.jobs.completion.group.borrow().is_some() {
            return Some(
                self.jobs
                    .completion
                    .record_cause(er_new!(phase, panic_tree(payload)))
                    .0,
            );
        }
        self.jobs.save_panic(phase, payload);
        None
    }
}

impl jobs::Jobs {
    pub(super) fn save_panic(&self, phase: crate::AktorPhase, payload: &Payload) {
        if self.completion.group.borrow().is_some() {
            self.completion
                .record_cause(er_new!(phase, panic_tree(payload)));
            return;
        }
        let diagnostic = er_new!(
            OwnerError::<()>::Runner,
            During::new(phase).er_add(panic_tree(payload))
        )
        .into();
        self.completion.diagnostics.borrow_mut().push(diagnostic);
    }
}

#[cfg(any(
    feature = "embassy_cross_core",
    all(
        feature = "wasm_threads",
        target_family = "wasm",
        target_feature = "atomics"
    )
))]
pub async fn catch<F: Future>(
    future: F,
    report: impl Fn(bool, &Box<dyn Any + Send>),
) -> Result<F::Output, Box<dyn Any + Send>> {
    catch_pinned(Box::pin(future), |dropped, payload, _| {
        report(dropped, payload)
    })
    .await
}

pub(crate) async fn catch_pinned<F: Future + ?Sized>(
    mut future: Pin<Box<F>>,
    mut report: impl FnMut(bool, &Payload, bool),
) -> Result<F::Output, Payload> {
    let result =
        poll_fn(
            |cx| match panic::catch_unwind(AssertUnwindSafe(|| future.as_mut().poll(cx))) {
                Ok(result) => result.map(Ok),
                Err(payload) => Poll::Ready(Err(payload)),
            },
        )
        .await;

    if let Err(payload) = &result {
        report(false, payload, false);
    }

    let discarded = panic::catch_unwind(AssertUnwindSafe(|| drop(future)));

    if let (Ok(_), Err(payload)) = (&result, &discarded) {
        report(true, payload, false);
    }
    let mut secondary = |payload| {
        report(true, &payload, true);
        dispose_with(payload, |nested| report(true, nested, true));
    };

    match (result, discarded) {
        (Ok(output), Ok(())) => Ok(output),
        (Err(payload), discarded) => {
            if let Err(dropped) = discarded {
                secondary(dropped);
            }

            Err(payload)
        }
        (Ok(output), Err(payload)) => {
            if let Err(dropped) = panic::catch_unwind(AssertUnwindSafe(|| drop(output))) {
                secondary(dropped);
            }

            Err(payload)
        }
    }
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
        if let Err(payload) = panic::catch_unwind(AssertUnwindSafe(|| action(value))) {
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

/// Runs `action` on each value on its own. The first panic unwinds, or goes to `record` when the
/// thread already does. Later ones always go to `record`.
pub fn run_each<T>(
    values: impl IntoIterator<Item = T>,
    action: impl FnMut(T),
    mut record: impl FnMut(&Payload),
) {
    if let Some(payload) = capture_each(values, action, &mut record) {
        // Drop impls wake too, a second panic while unwinding would abort.
        if std::thread::panicking() {
            record(&payload);
            dispose_with(payload, record);
        } else {
            panic::resume_unwind(payload);
        }
    }
}

pub fn wake_each(wakers: impl IntoIterator<Item = Waker>, record: impl FnMut(&Payload)) {
    run_each(wakers, Waker::wake, record);
}

pub fn discard_hooks<S>(
    hooks: super::hooks::CallHooks<S>,
    mut secondary: impl FnMut(&Box<dyn Any + Send>),
) -> Option<Box<dyn Any + Send>> {
    let mut primary = discard([hooks.before_each, hooks.after_each], &mut secondary);

    if let Some(payload) = discard(hooks.intervals, &mut secondary) {
        if primary.is_none() {
            primary = Some(payload);
        } else {
            secondary(&payload);
            dispose_with(payload, &mut secondary);
        }
    }

    primary
}
