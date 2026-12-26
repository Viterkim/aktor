use super::*;
#[cfg(feature = "std")]
use crate::panic::{dispose_with, panics_in};

impl<Clock: AktorGroupClock> Drop for Driver<Clock> {
    fn drop(&mut self) {
        let control = &self.kill.control;
        if control.published.get() {
            return;
        }

        let message = if control.shutdown_hook.borrow().is_some() {
            "The local shutdown driver was dropped. A pending shutdown callback can only finish while a caller waits for the report."
        } else {
            crate::report::LOST_REPORT
        };
        let loss = self.kill.fail(AktorFailureInput::from_tree(er_new!(
            crate::AktorFailureSource::GroupDriver,
            message
        )));

        control.driver_loss.set(Some(loss));

        let entries = core::mem::take(&mut *self.owners.borrow_mut());

        for entry in entries.into_iter().rev() {
            shutdown::drop_owner(&self.kill, entry);
        }

        finish_without_driver(control);
    }
}

pub fn finish_without_driver<Clock: AktorGroupClock>(control: &Rc<Control<Clock>>) {
    // The executor's queue may still be borrowed, so poll without a waker. Whoever waits for the report polls it again.
    let mut cx = core::task::Context::from_waker(core::task::Waker::noop());
    if poll_final_hook(control, &mut cx).is_ready() {
        control.publish();
    } else {
        control.wake();
    }
}

pub fn prepare_callback<Clock: AktorGroupClock>(control: &Rc<Control<Clock>>) {
    let Some(run) = control.shutdown_hook.borrow_mut().take() else {
        return;
    };

    let report = control.freeze().clone();
    let until = Clock::deadline(crate::report::callback_time(control.grace));
    let mut timer = Clock::wait(until);
    let mut hook = run(report);
    let recording = Rc::downgrade(control);

    *control.final_hook.borrow_mut() = Some(Box::pin(poll_fn(move |cx| {
        let polled = hook.as_mut().poll(cx);

        let late = Clock::deadline(Duration::ZERO) > until;
        if late || (polled.is_pending() && timer.as_mut().poll(cx).is_ready()) {
            if let Some(recording) = recording.upgrade() {
                recording.record_failure(
                    recording.root,
                    AktorFailureInput::from_tree(er_new!(
                        crate::AktorFailureSource::ShutdownCallback,
                        "Shutdown callback exceeded its deadline"
                    )),
                );
            }
            return Poll::Ready(());
        }
        polled
    })));
}

pub fn poll_final_hook<Clock: AktorGroupClock>(
    control: &Rc<Control<Clock>>,
    cx: &mut core::task::Context<'_>,
) -> Poll<()> {
    match control.observer.get() {
        Observer::Startup => {
            control.observer.set(Observer::RolledBack);
            control.wake();
            return Poll::Pending;
        }
        Observer::RolledBack => return Poll::Pending,
        Observer::Shutdown => {}
    }

    prepare_callback(control);
    if control.polling_final.get() {
        return Poll::Pending;
    }
    let Some(mut future) = control.final_hook.borrow_mut().take() else {
        return Poll::Ready(());
    };

    control.polling_final.set(true);

    let polled = capture(
        || future.as_mut().poll(cx),
        |_, error| {
            control.record_failure(
                control.root,
                AktorFailureInput::from_tree(er_new!(
                    crate::AktorFailureSource::ShutdownCallback,
                    error
                )),
            );
        },
    )
    .unwrap_or(Poll::Ready(()));

    control.polling_final.set(false);
    if polled.is_pending() {
        *control.final_hook.borrow_mut() = Some(future);
    } else {
        contain(
            || drop(future),
            |error| {
                control.record_failure(
                    control.root,
                    AktorFailureInput::from_tree(er_new!(
                        crate::AktorFailureSource::ShutdownCallback,
                        error
                    )),
                );
            },
        );
    }
    polled
}

pub fn contain(action: impl FnOnce(), mut record: impl FnMut(Vec<crate::report::Panicked>)) {
    capture(action, |_, error| record(error));
}

pub(super) fn capture<T>(
    action: impl FnOnce() -> T,
    record: impl FnMut(bool, Vec<crate::report::Panicked>),
) -> Option<T> {
    #[cfg(feature = "std")]
    {
        match crate::panic::catch(action) {
            Ok(output) => Some(output),
            Err(payload) => {
                let mut record = record;
                if !payload.is::<crate::local::panic::Reported>() {
                    record(false, panics_in(&payload));
                }
                dispose_with(payload, |nested| record(true, panics_in(nested)));
                None
            }
        }
    }
    #[cfg(not(feature = "std"))]
    {
        let _ = record;
        Some(action())
    }
}

pub fn poll_owners<Clock: AktorGroupClock>(
    driver: &Driver<Clock>,
    cx: &mut core::task::Context<'_>,
) {
    let Driver { kill, owners } = driver;
    let control = &kill.control;
    let mut entries = core::mem::take(&mut *owners.borrow_mut());

    for entry in entries.iter_mut() {
        if entry.finished {
            continue;
        }

        let record = |phase, error| {
            kill.owner_failure(
                entry.id,
                AktorFailureInput::from_tree(er_new!(
                    crate::AktorFailureSource::Actor {
                        id: (),
                        name: entry.name.clone(),
                        kind: entry.kind,
                        phase,
                    },
                    error
                )),
            );
        };
        // When the driver gets polled late that isn't the actor's fault, so the grace starts now.
        let current = || control.turn.get().filter(|turn| turn.actor == entry.id);
        if let Some(mut turn) = current()
            && Clock::deadline(Duration::ZERO) > turn.grace
        {
            turn.grace = Clock::deadline(control.grace);
            control.turn.set(Some(turn));
        }

        let polled = capture(
            || entry.owner.as_mut().poll(cx),
            |dropped, error| {
                let phase = if dropped {
                    crate::AktorPhase::Drop
                } else {
                    crate::AktorPhase::Runner
                };
                record(phase, error);
            },
        );
        match polled {
            Some(Poll::Pending) => continue,
            Some(Poll::Ready(())) => {}
            None => {
                let owner = core::mem::replace(&mut entry.owner, Box::pin(async {}));
                contain(
                    || drop(owner),
                    |error| record(crate::AktorPhase::Drop, error),
                );
            }
        };

        let mut outcome = entry.shared.outcome();
        outcome.ran_past_grace |= !control.grace.is_zero()
            && current().is_some_and(|turn| Clock::deadline(Duration::ZERO) > turn.grace);

        control
            .report
            .borrow_mut()
            .attempt(entry.id, &entry.name, entry.kind, outcome.init)
            .owner_outcome(outcome);

        entry.finished = true;
        control.wake();
    }

    let registered = core::mem::take(&mut *owners.borrow_mut());

    entries.extend(registered);
    *owners.borrow_mut() = entries;
}
