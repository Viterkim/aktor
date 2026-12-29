use super::*;
use crate::{
    AktorPhase,
    panic::{dispose_with, panics_in, poll_caught},
};
use core::{
    future::poll_fn,
    pin::Pin,
    task::{Context, ready},
};

pub type Panics = Vec<crate::report::Panicked>;

pub(crate) struct Reported(pub Payload, pub Option<crate::FailureId>);

#[derive(Er)]
struct During {
    phase: AktorPhase,
}

pub(super) enum PanicSite {
    Poll,
    Drop,
    SecondaryDrop,
}

impl Shared {
    pub(super) fn resume(&self, reported: Reported) -> ! {
        if self.completion.group.borrow().is_some() {
            crate::panic::resume(Box::new(reported))
        }
        crate::panic::resume(reported.0)
    }

    pub fn resume_on_panic<F: Future + Unpin>(
        &self,
        phase: impl Fn() -> AktorPhase,
        future: F,
    ) -> impl Future<Output = F::Output> {
        let mut future = Some(future);

        poll_fn(move |cx| {
            self.poll_phase(&phase, &mut future, cx)
                .map(|result| result.unwrap_or_else(|panic| self.resume(panic)))
        })
    }

    pub fn catch_step<'a, F: Future + 'a>(
        &'a self,
        phase: AktorPhase,
        future: F,
        primary: &'a mut Option<Payload>,
    ) -> impl Future<Output = Result<F::Output, Panics>> + 'a {
        let mut future: Option<LocalFuture<'a, F::Output>> = Some(Box::pin(future));

        poll_fn(move |cx| {
            let Reported(payload, _) =
                match ready!(self.poll_phase(&|| phase.clone(), &mut future, cx)) {
                    Ok(value) => return Poll::Ready(Ok(value)),
                    Err(panic) => panic,
                };

            let error = panics_in(&payload);
            if primary.is_none() {
                *primary = Some(payload);
            } else {
                self.dispose_panic(payload);
            }

            Poll::Ready(Err(error))
        })
    }

    pub(super) fn poll_phase<F: Future + Unpin>(
        &self,
        phase: &dyn Fn() -> AktorPhase,
        future: &mut Option<F>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<F::Output, Reported>> {
        let mut id = None;
        let mut report = |site, payload: &Payload| {
            if payload.is::<Reported>() {
                return;
            }

            let failed = match site {
                PanicSite::Poll => phase(),
                PanicSite::Drop => AktorPhase::Drop,
                PanicSite::SecondaryDrop => return self.save_panic(AktorPhase::Drop, payload),
            };
            let failure = er_new!(failed, panics_in(payload));
            id = Some(self.completion.record_cause(failure).0);

            if matches!(
                phase(),
                AktorPhase::Start
                    | AktorPhase::Runner
                    | AktorPhase::Turn
                    | AktorPhase::Call { .. }
                    | AktorPhase::Interval
            ) {
                self.lost(id);
            }
        };

        let result = ready!(poll_and_drop(future, cx, &mut report));
        Poll::Ready(
            result.map_err(|payload| match payload.downcast::<Reported>() {
                Ok(reported) => *reported,
                Err(original) => Reported(original, id),
            }),
        )
    }

    pub(super) fn dispose_panic(&self, payload: Payload) {
        dispose_with(payload, |payload| {
            self.save_panic(AktorPhase::Drop, payload);
        });
    }

    pub(super) fn save_panic(&self, phase: AktorPhase, payload: &Payload) {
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

// Don't make this an async fn, then every step keeps its own copy of the future.
pub(super) fn poll_and_drop<F: Future + Unpin>(
    future: &mut Option<F>,
    cx: &mut Context<'_>,
    report: &mut dyn FnMut(PanicSite, &Payload),
) -> Poll<Result<F::Output, Payload>> {
    let Some(running) = future else {
        crate::message::consumed();
    };
    let result = ready!(poll_caught(Pin::new(running), cx));

    if let Err(payload) = &result {
        report(PanicSite::Poll, payload);
    }

    let discarded = crate::panic::catch(|| drop(future.take()));

    if let (Ok(_), Err(payload)) = (&result, &discarded) {
        report(PanicSite::Drop, payload);
    }

    let mut secondary = |payload| {
        report(PanicSite::SecondaryDrop, &payload);
        dispose_with(payload, |nested| report(PanicSite::SecondaryDrop, nested));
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
    secondary: impl FnMut(&Payload),
) -> Option<Payload> {
    capture_each(values, drop, secondary)
}

pub fn capture_each<T>(
    values: impl IntoIterator<Item = T>,
    mut action: impl FnMut(T),
    mut secondary: impl FnMut(&Payload),
) -> Option<Payload> {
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
    mut secondary: impl FnMut(&Payload),
) -> Option<Payload> {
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
