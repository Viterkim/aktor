use super::driver::{contain, poll_owners};
use super::*;
use crate::report::PanicErr;
#[cfg(test)]
use er::*;

pub async fn finish<Clock: AktorGroupClock>(group: AktorGroup<Clock>) -> AktorShutdownReport {
    let owners = group.owners.clone();
    let kill = group.killswitch();

    kill.stop_with(StopCause::Requested);

    let deadline = kill
        .control
        .deadline
        .get()
        .map(|deadlines| deadlines.close)
        .unwrap_or_else(|| Clock::deadline(Duration::ZERO));
    let changed = kill.control.changed.listen();

    let grace = kill.control.grace;
    let mut remaining = (0..owners.borrow().len()).rev();
    // The actor, its timer, and whether its calls were cancelled already.
    let mut current: Option<(usize, LocalFuture<'static, ()>, bool)> = None;

    // Stop dependants before closing admission on the actors they use.
    poll_fn(|cx| {
        changed.register(cx);
        poll_owners(&owners, cx, &kill.control);

        loop {
            if Clock::deadline(Duration::ZERO) >= deadline {
                return Poll::Ready(());
            }
            if let Some((index, until, cancelled)) = &mut current {
                let index = *index;

                if !owners.borrow()[index].finished {
                    if !*cancelled && until.as_mut().poll(cx).is_pending() {
                        break;
                    }

                    if !*cancelled {
                        *cancelled = true;

                        let entries = core::mem::take(&mut *owners.borrow_mut());

                        let entry = &entries[index];
                        kill.control.report.borrow_mut().past_grace(entry.id);
                        if let Some(cancel) = &entry.cancel {
                            contain(cancel, |error| {
                                record_drop(&kill, entry.id, &entry.name, entry.kind, error)
                            });
                        }

                        *owners.borrow_mut() = entries;
                        poll_owners(&owners, cx, &kill.control);
                        continue;
                    }

                    poll_owners(&owners, cx, &kill.control);
                    if owners.borrow()[index].finished {
                        continue;
                    }

                    // Release what the expired cleanup holds before the next actor runs its end.
                    let entry = owners.borrow_mut().remove(index);
                    drop_owner(&kill, entry);
                }

                current = None;
            }

            let Some(index) = remaining.next() else {
                return Poll::Ready(());
            };
            if owners.borrow()[index].finished {
                continue;
            }

            // The closure can call back into the group, so the owners aren't borrowed meanwhile.
            let entries = core::mem::take(&mut *owners.borrow_mut());

            let entry = &entries[index];
            let owner_deadline = Clock::deadline(grace);
            let until = if deadline < owner_deadline {
                deadline
            } else {
                owner_deadline
            };

            kill.control.owner_deadline.set(Some((entry.id, until)));
            contain(
                || (entry.shutdown)(),
                |error| record_drop(&kill, entry.id, &entry.name, entry.kind, error),
            );

            *owners.borrow_mut() = entries;
            // One wait per owner, a second alarm used to wake the driver after it returned. This one can
            // still fire late: Embassy keeps a dropped timer's waker until its deadline, so the task's pool
            // slot stays Busy until then.
            current = Some((index, Clock::wait(until), false));
            poll_owners(&owners, cx, &kill.control);
        }

        Poll::Pending
    })
    .await;

    let entries = core::mem::take(&mut *owners.borrow_mut());

    for (index, entry) in entries.into_iter().enumerate().rev() {
        let id = entry.id;
        let unstarted = !entry.finished && index < remaining.len();
        drop_owner(&kill, entry);
        if unstarted {
            let mut report = kill.control.report.borrow_mut();
            report.set_exit(id, OwnerExit::EndNotStarted);
        }
    }

    poll_fn(|cx| {
        changed.register(cx);
        super::driver::poll_final_hook(&kill.control, cx)
    })
    .await;
    kill.control.publish().clone()
}

fn drop_owner<Clock: AktorGroupClock>(kill: &AktorKillSwitch<Clock>, entry: Entry) {
    let record = |error| record_drop(kill, entry.id, &entry.name, entry.kind, error);
    contain(|| drop(entry.owner), record);
    contain(|| drop(entry.shutdown), record);

    if !entry.finished {
        let status = (entry.status)();
        let retirement = status.retirement();
        let mut report = kill.control.report.borrow_mut();

        report
            .actor_mut(entry.id)
            .expect("registered actor")
            .owner_outcome(OwnerOutcome {
                retirement,
                init: status.init,
                ran_past_grace: status.ran_past_grace,
            });
    }
}

fn record_drop<Clock: AktorGroupClock>(
    kill: &AktorKillSwitch<Clock>,
    actor: crate::ActorId,
    name: &str,
    kind: crate::AktorExecution,
    error: ErTree<PanicErr>,
) {
    kill.owner_failure(
        actor,
        AktorFailureInput::from_tree(er_new!(
            crate::AktorFailureSource::Actor {
                id: (),
                name: name.into(),
                kind,
                phase: crate::AktorPhase::Drop,
            },
            error
        )),
    );
}

#[cfg(all(test, feature = "std"))]
mod tests {
    use super::*;
    use core::{
        pin::Pin,
        task::{Context, Waker},
    };

    struct Timer(bool);
    impl Future for Timer {
        type Output = ();

        fn poll(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<()> {
            assert!(!self.0, "completed shutdown timer polled again");
            self.0 = true;
            Poll::Ready(())
        }
    }

    struct Clock;
    impl AktorGroupClock for Clock {
        type Deadline = ();

        fn deadline(_: Duration) {}

        fn wait(_: ()) -> LocalFuture<'static, ()> {
            Box::pin(Timer(false))
        }
    }

    #[test]
    fn deadline() -> ErTest {
        for draining in [false, true] {
            for synchronous in [false, true] {
                let mut group = AktorGroup::<Clock>::with_grace(Duration::from_secs(5));
                let completed = group.wait_until_closed();
                let notified = Rc::new(Cell::new(0));
                let notify = notified.clone();

                if synchronous {
                    group
                        .on_shutdown(move |_| notify.set(notify.get() + 1))
                        .er_test()?;
                } else {
                    group
                        .on_shutdown(async move |_| {
                            notify.set(notify.get() + 1);
                            core::future::pending::<()>().await;
                        })
                        .er_test()?;
                }

                let mut listener = group.listen().er_test()?;
                group
                    .register_observed_owner(
                        "owner".into(),
                        crate::AktorExecution::Local,
                        Box::new(|| {}),
                        None,
                        Box::new(|| OwnerStatus {
                            cleanup: CleanupStatus::Returned,
                            init: crate::InitState::Ready,
                            ran_past_grace: false,
                        }),
                        Box::pin(async move {
                            if draining {
                                core::future::pending::<()>().await;
                            }
                            None
                        }),
                    )
                    .er_test()?;
                group.killswitch().stop_with(StopCause::Requested);

                let mut cx = Context::from_waker(Waker::noop());
                let Poll::Ready(report) = listener.as_mut().poll(&mut cx) else {
                    panic!("expired shutdown did not finish");
                };

                assert_eq!(report.failed(), draining);
                assert_eq!(
                    report.actors[0].retirement() == Some(OwnerExit::EndNotStarted),
                    draining
                );
                assert_eq!(notified.get(), 1);
                let mut published = completed;
                assert!(
                    matches!(published.as_mut().poll(&mut cx), Poll::Ready(report) if report.failed() == draining)
                );
            }
        }

        Ok(())
    }
}
