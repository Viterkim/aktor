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
        control.tasks.cancel();

        let entries = core::mem::take(&mut *self.owners.borrow_mut());

        for entry in entries.into_iter().rev() {
            shutdown::drop_owner(&self.kill, entry);
        }

        finish_without_driver(control);
    }
}

pub fn finish_without_driver<Clock: AktorGroupClock>(control: &Rc<Control<Clock>>) {
    // The executor queue can still be borrowed. Use a noop waker and let the next report poll drive shutdown.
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
    let Some(grace) = control.grace else {
        let hook = run(report);
        *control.final_hook.borrow_mut() = Some(hook);
        return;
    };

    let deadline = Clock::deadline(crate::report::callback_time(grace));
    let mut timer = Clock::wait(deadline);
    let mut hook = run(report);
    let recording = Rc::downgrade(control);

    *control.final_hook.borrow_mut() = Some(Box::pin(poll_fn(move |cx| {
        let polled = hook.as_mut().poll(cx);

        let late = Clock::deadline(Duration::ZERO) > deadline;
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

    let record = |error: Vec<crate::report::Panicked>| {
        let failure = er_new!(crate::AktorFailureSource::ShutdownCallback, error);
        control.record_failure(control.root, AktorFailureInput::from_tree(failure));
    };

    control.polling_final.set(true);
    let polled =
        capture(|| future.as_mut().poll(cx), |_, error| record(error)).unwrap_or(Poll::Ready(()));
    control.polling_final.set(false);

    if polled.is_pending() {
        *control.final_hook.borrow_mut() = Some(future);
    } else {
        contain(|| drop(future), record);
    }

    polled
}

pub fn contain(action: impl FnOnce(), mut record: impl FnMut(Vec<crate::report::Panicked>)) {
    capture(action, |_, error| record(error));
}

pub(in crate::local) fn capture<T>(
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
    kill.control.tasks.poll(cx, || kill.control.expired());
    let mut entries = core::mem::take(&mut *owners.borrow_mut());

    for entry in &mut entries {
        if kill.control.expired() {
            break;
        }
        if !entry.finished {
            poll_owner(kill, entry, cx);
        }
    }

    let registered = core::mem::take(&mut *owners.borrow_mut());
    entries.extend(registered);
    *owners.borrow_mut() = entries;
}

pub fn poll_owner<Clock: AktorGroupClock>(
    kill: &AktorKillSwitch<Clock>,
    entry: &mut Entry,
    cx: &mut core::task::Context<'_>,
) {
    let control = &kill.control;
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
        Some(Poll::Pending) => return,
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
    outcome.ran_past_grace |= control.expired();

    control
        .report
        .borrow_mut()
        .attempt(entry.id, &entry.name, entry.kind, outcome.init)
        .owner_outcome(outcome);

    entry.finished = true;
    control.wake();
}
