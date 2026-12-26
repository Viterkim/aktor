use super::driver::{contain, poll_owners};
use super::*;
use crate::AktorStuck;

#[derive(Clone, Copy)]
enum Step {
    Turn,
    Grace,
    LongWait,
    CallCut,
    End,
}

pub async fn drive<Clock: AktorGroupClock>(driver: Driver<Clock>) -> CloseRecord {
    let Driver { kill, owners } = &driver;
    let changed = kill.control.changed.listen();
    poll_fn(|cx| {
        changed.register(cx);
        poll_owners(&driver, cx);

        if kill.is_stopping() {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    })
    .await;

    drop(changed);
    kill.stop_with(StopCause::Requested);

    let grace = kill.control.grace;
    let reserve = crate::report::reserve(grace);
    let mut cutoff = Clock::deadline(crate::report::shutdown_budget(grace, owners.borrow().len()));
    let changed = kill.control.changed.listen();

    let mut remaining = (0..owners.borrow().len()).rev();
    let mut current: Option<(usize, LocalFuture<'static, ()>, Step)> = None;
    let mut waited = false;

    let make_room = |cutoff: &mut Clock::Deadline, ends: usize, waited: bool| {
        let owners = owners.borrow();
        let mut left = owners[..ends].iter();
        let long_wait = !waited && left.any(|entry| entry.stuck == AktorStuck::Leave);

        let needed = Clock::deadline(if long_wait {
            crate::report::shutdown_budget(grace, ends)
        } else {
            crate::report::end_budget(grace, ends)
        });
        if needed > *cutoff {
            *cutoff = needed;
        }
    };

    // Close in reverse order, the `end` of a later actor can still call the earlier ones.
    poll_fn(|cx| {
        changed.register(cx);
        poll_owners(&driver, cx);

        loop {
            if let Some((index, until, step)) = &mut current {
                let index = *index;
                let stuck = owners.borrow()[index].stuck;

                if owners.borrow()[index].finished {
                    let outcome = owners.borrow()[index].shared.outcome();
                    waited |= stuck == AktorStuck::Leave && outcome.ran_past_grace;
                } else {
                    let turn = kill.control.turn.get();
                    let end = turn.and_then(|turn| turn.cut);
                    match (*step, end) {
                        (Step::Turn, Some(_)) => {
                            make_room(&mut cutoff, index + 1, waited);
                            *until = Clock::wait_turns(kill.control.grace);
                            *step = Step::Grace;
                        }
                        (Step::CallCut, Some(_)) => {
                            *until = Clock::wait_turns(kill.control.grace);
                            *step = Step::End;
                        }
                        (Step::Turn | Step::CallCut, None)
                        | (Step::Grace | Step::LongWait | Step::End, _) => {}
                    }

                    if until.as_mut().poll(cx).is_pending() {
                        break;
                    }
                    waited |= match step {
                        Step::LongWait => true,
                        Step::Turn | Step::Grace | Step::CallCut | Step::End => false,
                    };

                    // Only the first actor that hangs gets the long wait, otherwise ten of them wait ten times.
                    let long_wait = stuck == AktorStuck::Leave && !waited;
                    let next = match (*step, end) {
                        (Step::Turn | Step::Grace, _) if long_wait => {
                            Some((Step::LongWait, cutoff))
                        }
                        (Step::LongWait, Some(cut)) => Some((Step::End, cut)),
                        (Step::Turn | Step::LongWait, None) => {
                            Some((Step::CallCut, Clock::deadline(reserve)))
                        }
                        (Step::Turn, Some(_)) | (Step::Grace | Step::CallCut | Step::End, _) => {
                            None
                        }
                    };

                    let id = owners.borrow()[index].id;
                    if !grace.is_zero() {
                        kill.control.report.borrow_mut().past_grace(id);
                    }

                    if let Some((next, deadline)) = next {
                        *until = Clock::wait(deadline);
                        *step = next;

                        if let Step::CallCut = next {
                            make_room(&mut cutoff, index + 1, waited);
                            let turn = turn.map(|turn| Turn {
                                patience: None,
                                ..turn
                            });
                            kill.control.turn.set(turn);
                            cut_owner(&driver, index, Cut::Call);
                            poll_owners(&driver, cx);
                        }
                        continue;
                    }

                    waited |= stuck == AktorStuck::Leave;
                    cut_owner(&driver, index, Cut::All);
                    poll_owners(&driver, cx);
                    poll_owners(&driver, cx);

                    if !owners.borrow()[index].finished {
                        let entry = owners.borrow_mut().remove(index);
                        drop_owner(kill, entry);
                    }
                }

                current = None;
            }

            make_room(&mut cutoff, remaining.len(), waited);
            let Some(index) = remaining.next() else {
                return Poll::Ready(());
            };
            if owners.borrow()[index].finished {
                continue;
            }

            // Closing can call back into the group, so never keep the owners borrowed here.
            let entries = core::mem::take(&mut *owners.borrow_mut());

            let entry = &entries[index];
            let until = Clock::deadline(grace);
            let long_wait = entry.stuck == AktorStuck::Leave && !waited;
            kill.control.turn.set(Some(Turn {
                actor: entry.id,
                grace: until,
                patience: long_wait.then_some(cutoff),
                cut: None,
            }));
            contain(
                || entry.shared.close(),
                |error| record_drop(kill, entry.id, &entry.name, entry.kind, error),
            );

            *owners.borrow_mut() = entries;
            current = Some((index, Clock::wait_turns(grace), Step::Turn));
            poll_owners(&driver, cx);
        }

        Poll::Pending
    })
    .await;

    let entries = core::mem::take(&mut *owners.borrow_mut());

    for entry in entries.into_iter().rev() {
        drop_owner(kill, entry);
    }

    poll_fn(|cx| {
        changed.register(cx);
        super::driver::poll_final_hook(&kill.control, cx)
    })
    .await;

    drop(changed);

    #[cfg(feature = "embassy")]
    if Clock::EXECUTION == crate::AktorExecution::EmbassyLocal {
        // Embassy can't reuse a task while a wake is queued, so finish on a fresh poll.
        event::yield_now().await;
    }

    kill.control.publish().clone()
}

fn cut_owner<Clock: AktorGroupClock>(driver: &Driver<Clock>, index: usize, cut: Cut) {
    let Driver { kill, owners } = driver;
    let entries = core::mem::take(&mut *owners.borrow_mut());
    let entry = &entries[index];

    contain(
        || entry.shared.cut_off(cut),
        |error| record_drop(kill, entry.id, &entry.name, entry.kind, error),
    );
    *owners.borrow_mut() = entries;
}

pub fn drop_owner<Clock: AktorGroupClock>(kill: &AktorKillSwitch<Clock>, entry: Entry) {
    let record = |error| record_drop(kill, entry.id, &entry.name, entry.kind, error);
    if !entry.finished {
        contain(|| entry.shared.close(), record);
    }
    contain(|| drop(entry.owner), record);

    if !entry.finished {
        let outcome = entry.shared.outcome();
        kill.control
            .report
            .borrow_mut()
            .attempt(entry.id, &entry.name, entry.kind, outcome.init)
            .owner_outcome(outcome);
    }

    contain(|| drop(entry.shared), record);
}

fn record_drop<Clock: AktorGroupClock>(
    kill: &AktorKillSwitch<Clock>,
    actor: crate::ActorId,
    name: &str,
    kind: crate::AktorExecution,
    error: Vec<crate::report::Panicked>,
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
