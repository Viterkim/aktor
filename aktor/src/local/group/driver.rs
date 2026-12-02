use super::*;
#[cfg(feature = "std")]
use crate::panic::{dispose_with, panic_tree};
use crate::report::PanicErr;

impl<Clock: AktorGroupClock> Drop for Driver<Clock> {
    fn drop(&mut self) {
        if self.control.published.get() {
            return;
        }

        let kill = AktorKillSwitch {
            control: self.control.clone(),
            startup_failure: crate::start_context::Registration::new(self.control.root),
        };

        let message = if self.control.shutdown_hook.borrow().is_some() {
            "The local shutdown driver was dropped. A pending shutdown callback can only finish while a caller waits for the report."
        } else {
            crate::report::LOST_REPORT
        };
        let loss = kill.fail(er_new!(crate::AktorFailureSource::GroupDriver, message).into());

        self.control.driver_loss.set(Some(loss));

        let entries = core::mem::take(&mut *self.owners.borrow_mut());

        for entry in entries.into_iter().rev() {
            let record = |error| {
                kill.owner_failure(
                    entry.id,
                    er_new!(
                        crate::AktorFailureSource::Actor {
                            id: (),
                            name: entry.name.clone(),
                            kind: entry.kind,
                            phase: crate::AktorPhase::Drop,
                        },
                        error
                    )
                    .into(),
                );
            };
            contain(entry.shutdown, record);
            contain(|| drop(entry.owner), record);

            if !entry.finished {
                let status = (entry.status)();
                let retirement = status.retirement();
                self.control
                    .report
                    .borrow_mut()
                    .actor_mut(entry.id)
                    .expect("registered actor")
                    .owner_outcome(OwnerOutcome {
                        retirement,
                        init: status.init,
                        ran_past_grace: false,
                    });
            }
        }

        finish_without_driver(&self.control);
    }
}

pub fn finish_without_driver<Clock: AktorGroupClock>(control: &Rc<Control<Clock>>) {
    // The executor may still hold its queue borrowed. A waiter drives a pending callback.
    let mut cx = core::task::Context::from_waker(core::task::Waker::noop());
    if poll_final_hook(control, &mut cx).is_ready() {
        control.publish();
    } else {
        control.changed.notify();
    }
}

pub fn prepare_callback<Clock: AktorGroupClock>(control: &Rc<Control<Clock>>) {
    let Some(run) = control.shutdown_hook.borrow_mut().take() else {
        return;
    };

    let report = control.freeze().clone();
    let budget = Clock::deadline(crate::report::callback_budget(control.grace));
    let mut timer = Clock::wait(budget);
    let hard_deadline = control.deadline.get().unwrap_or(budget);
    let mut hard = Clock::wait(hard_deadline);
    let mut hook = run(report);
    let recording = Rc::downgrade(control);

    *control.final_hook.borrow_mut() = Some(Box::pin(poll_fn(move |cx| {
        let polled = hook.as_mut().poll(cx);
        let now = Clock::deadline(core::time::Duration::ZERO);
        if now > hard_deadline
            || now > budget
            || (polled.is_pending()
                && (timer.as_mut().poll(cx).is_ready() || hard.as_mut().poll(cx).is_ready()))
        {
            if let Some(recording) = recording.upgrade() {
                recording.record_failure(
                    recording.root,
                    er_new!(
                        crate::AktorFailureSource::ShutdownCallback,
                        "Shutdown callback exceeded its deadline"
                    )
                    .into(),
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
            control.changed.notify();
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
                er_new!(crate::AktorFailureSource::ShutdownCallback, error).into(),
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
                    er_new!(crate::AktorFailureSource::ShutdownCallback, error).into(),
                );
            },
        );
    }
    polled
}

impl OwnerStatus {
    pub fn retirement(&self) -> OwnerExit {
        match self.cleanup {
            CleanupStatus::Returned => OwnerExit::Released,
            CleanupStatus::Interrupted => OwnerExit::Terminated,
        }
    }
}

pub fn contain(action: impl FnOnce(), mut record: impl FnMut(ErTree<PanicErr>)) {
    capture(action, |_, error| record(error));
}

pub(super) fn capture<T>(
    action: impl FnOnce() -> T,
    record: impl FnMut(bool, ErTree<PanicErr>),
) -> Option<T> {
    #[cfg(feature = "std")]
    {
        use std::panic::{AssertUnwindSafe, catch_unwind};
        match catch_unwind(AssertUnwindSafe(action)) {
            Ok(output) => Some(output),
            Err(payload) => {
                let mut record = record;
                if !payload.is::<crate::local::panic::Reported>() {
                    record(false, panic_tree(&payload));
                }
                dispose_with(payload, |nested| record(true, panic_tree(nested)));
                None
            }
        }
    }
    #[cfg(not(feature = "std"))]
    {
        // Embedded panic handlers never return a payload to this driver.
        let _ = record;
        Some(action())
    }
}

pub fn poll_owners<Clock: AktorGroupClock>(
    owners: &RefCell<Vec<Entry>>,
    cx: &mut core::task::Context<'_>,
    control: &Rc<Control<Clock>>,
) {
    let mut entries = core::mem::take(&mut *owners.borrow_mut());

    for entry in entries.iter_mut() {
        if entry.finished {
            continue;
        }

        let kill = || AktorKillSwitch {
            control: control.clone(),
            startup_failure: crate::start_context::Registration::new(entry.id),
        };
        let record = |phase, error| {
            kill().owner_failure(
                entry.id,
                er_new!(
                    crate::AktorFailureSource::Actor {
                        id: (),
                        name: entry.name.clone(),
                        kind: entry.kind,
                        phase,
                    },
                    error
                )
                .into(),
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
            Some(Poll::Pending) => continue,
            Some(Poll::Ready(error)) => {
                if let Some(error) = error {
                    kill().owner_failure(entry.id, error);
                }
            }
            None => {
                let owner = core::mem::replace(&mut entry.owner, Box::pin(async { None }));
                contain(
                    || drop(owner),
                    |error| record(crate::AktorPhase::Drop, error),
                );
            }
        };

        entry.finished = true;
        control.changed.notify();
        let status = (entry.status)();
        let retirement = status.retirement();
        let mut report = control.report.borrow_mut();

        report
            .actor_mut(entry.id)
            .expect("registered actor")
            .owner_outcome(OwnerOutcome {
                retirement,
                init: status.init,
                ran_past_grace: status.ran_past_grace,
            });
    }

    let registered = core::mem::take(&mut *owners.borrow_mut());

    entries.extend(registered);
    *owners.borrow_mut() = entries;
}
