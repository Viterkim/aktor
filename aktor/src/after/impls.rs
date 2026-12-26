use super::*;
use crate::{
    AktorHow,
    group::shutdown_deadline,
    impls::spawn_thread,
    panic::{caught, lines},
    report::{Verdict, tell_open},
};
use core::time::Duration;
use std::io;

/// Runs something later unless you drop what you get, like a word about a lock that takes long.
///
/// They all share one thread, and one that takes long doesn't hold up the others. When it's running already the drop
/// doesn't wait for it.
#[track_caller]
pub fn aktor_after(wait: Duration, run: impl FnOnce() + Send + 'static) -> AktorAfter {
    let caller = Location::caller();
    let until = shutdown_deadline(Instant::now(), wait);

    let mut clock = CLOCK.lock();
    let at = (until, clock.next);
    clock.next += 1;
    let later = Later {
        run: Box::new(run),
        caller,
    };
    clock.waiting.insert(at, later);

    let watched = match clock.watched {
        true => Ok(()),
        false => clock.watch(),
    };
    let never_runs = watched.is_err().then(|| clock.waiting.remove(&at));
    drop(clock);
    drop(never_runs);

    match watched {
        Ok(()) => drop(CHANGED.notify_one()),
        Err(error) => tells(
            caller,
            AktorHow::NeverRan.into(),
            format!("there's no thread for an `aktor_after`, so it never runs: {error}"),
        ),
    }
    AktorAfter { at }
}

fn tells(caller: &'static Location<'static>, verdict: Verdict, report: String) {
    let what = crate::AktorWhat::Thread;
    tell_open("aktor_after".into(), what, Some(caller), (verdict, report));
}

impl Clock {
    fn watch(&mut self) -> io::Result<()> {
        spawn_thread("aktor after", Box::new(look))?;

        self.watched = true;
        Ok(())
    }
}

fn look() {
    let mut clock = CLOCK.lock();

    loop {
        let Some(first) = clock.waiting.first_entry() else {
            clock.watched = false;
            return;
        };
        let (until, _) = *first.key();
        if until > Instant::now() {
            CHANGED.wait_until(&mut clock, until);
            continue;
        }

        let Later { run, caller } = first.remove();
        // `run` can take long, so another thread looks after the rest.
        clock.watched = false;
        let relieved = match clock.waiting.is_empty() {
            true => Ok(()),
            false => clock.watch(),
        };
        drop(clock);

        if let Err(error) = &relieved {
            tells(
                caller,
                AktorHow::NeverRan.into(),
                format!(
                    "there's no second thread for `aktor_after`, the others wait for this one: {error}"
                ),
            );
        }
        if let Err(panics) = caught(run) {
            tells(
                caller,
                Verdict::panicked(&panics),
                format!("an `aktor_after` broke\n{}", lines(&panics)),
            );
        }

        clock = CLOCK.lock();
        if relieved.is_ok() || clock.watched {
            return;
        }
        clock.watched = true;
    }
}

impl Drop for AktorAfter {
    fn drop(&mut self) {
        let mut clock = CLOCK.lock();
        let gone = clock.waiting.remove(&self.at);
        let last = clock.waiting.is_empty();
        drop(clock);

        if last {
            CHANGED.notify_one();
        }
        drop(gone);
    }
}

shows! {
    [] AktorAfter (after => runs_in: after.at.0.saturating_duration_since(Instant::now()));
}
