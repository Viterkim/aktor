use super::driver::{contain, poll_owner, poll_owners};
use super::*;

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

    let mut timer = kill.control.deadline.get().map(Clock::wait);
    let tasks = &kill.control.tasks;
    let count = owners.borrow().len();

    // A final save can call an actor, and an actor's end can start another save.
    let mut remaining = (0..count).rev();
    let mut closing = None;
    loop {
        if closing.is_some() || !tasks.is_empty() {
            let done = poll_fn(|cx| {
                changed.register(cx);
                if kill.control.expired()
                    || timer
                        .as_mut()
                        .is_some_and(|timer| timer.as_mut().poll(cx).is_ready())
                {
                    return Poll::Ready(false);
                }

                poll_owners(&driver, cx);
                if tasks.is_empty()
                    && closing.is_none_or(|index: usize| owners.borrow()[index].finished)
                {
                    Poll::Ready(true)
                } else {
                    Poll::Pending
                }
            })
            .await;
            if !done {
                break;
            }
        }

        let Some(index) = remaining.find(|&index| !owners.borrow()[index].finished) else {
            break;
        };
        if kill.control.expired() {
            break;
        }

        close_owner(&driver, index);
        closing = Some(index);
    }

    tasks.cancel();
    drop(timer);
    let entries = core::mem::take(&mut *owners.borrow_mut());
    for mut entry in entries.into_iter().rev() {
        if !entry.finished {
            contain(
                || entry.shared.cut_off(),
                |error| record_drop(kill, entry.id, &entry.name, entry.kind, error),
            );
            poll_fn(|cx| {
                poll_owner(kill, &mut entry, cx);
                Poll::Ready(())
            })
            .await;
        }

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

fn close_owner<Clock: AktorGroupClock>(driver: &Driver<Clock>, index: usize) {
    let Driver { kill, owners } = driver;
    // Closing can call back into the group, so never keep the owners borrowed here.
    let entries = core::mem::take(&mut *owners.borrow_mut());
    let entry = &entries[index];
    if let Some(actor) = kill.control.report.borrow_mut().actor_mut(entry.id) {
        actor.stopping.get_or_insert_with(clock::now);
    }

    kill.control.turn.set(Some(Turn {
        actor: entry.id,
        ending: false,
    }));

    contain(
        || entry.shared.close(),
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
