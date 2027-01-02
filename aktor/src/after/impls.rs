use super::*;
use crate::{
    AktorHow,
    group::shutdown_deadline,
    impls::spawn_thread,
    panic::{caught, lines},
    report::{Verdict, report_to_open_app},
};
use core::time::Duration;
use std::io;

/// Run a closure after `wait`, e.g. to warn about a slow lock. Drop the returned guard to cancel it.
///
/// Pending timers share a thread. Once the thread removes your callback from the queue,
/// dropping the guard won't cancel the callback or wait for it to finish.
#[track_caller]
pub fn aktor_after(wait: Duration, run: impl FnOnce() + Send + 'static) -> AktorAfter {
    let caller = Location::caller();
    let deadline = shutdown_deadline(Instant::now(), wait);

    let mut clock = CLOCK.lock();
    let at = (deadline, clock.next);
    clock.next += 1;
    let timer = Timer {
        run: Box::new(run),
        caller,
    };
    clock.waiting.insert(at, timer);

    match clock.start_thread() {
        Ok(()) => {
            drop(clock);
            CHANGED.notify_one();
        }
        Err(error) => {
            let rejected = clock.waiting.remove(&at);
            drop(clock);
            drop(rejected);

            report_failure(
                caller,
                AktorHow::NeverRan.into(),
                format!("`aktor_after` cancelled. Failed to start timer thread: {error}"),
            );
        }
    }

    AktorAfter { at }
}

fn report_failure(caller: &'static Location<'static>, verdict: Verdict, report: String) {
    let what = crate::AktorWhat::Thread;
    report_to_open_app("aktor_after".into(), what, Some(caller), (verdict, report));
}

impl Clock {
    fn start_thread(&mut self) -> io::Result<()> {
        if self.thread_running || self.waiting.is_empty() {
            return Ok(());
        }

        spawn_thread("aktor after", Box::new(run_timers))?;

        self.thread_running = true;
        Ok(())
    }
}

fn run_timers() {
    let mut clock = CLOCK.lock();

    loop {
        let Some(first) = clock.waiting.first_entry() else {
            clock.thread_running = false;
            return;
        };
        let (deadline, _) = *first.key();
        if deadline > Instant::now() {
            CHANGED.wait_until(&mut clock, deadline);
            continue;
        }

        let Timer { run, caller } = first.remove();

        // The callback can block. Start the next timer thread first.
        clock.thread_running = false;
        let replacement = clock.start_thread();
        drop(clock);

        if let Err(error) = &replacement {
            report_failure(
                caller,
                AktorHow::NeverRan.into(),
                format!(
                    "Could not start another timer thread. Pending `aktor_after` callbacks may be delayed until the current callback returns: {error}"
                ),
            );
        }
        if let Err(panics) = caught(run) {
            report_failure(
                caller,
                Verdict::panicked(&panics),
                format!("`aktor_after` callback panicked\n{}", lines(&panics)),
            );
        }

        clock = CLOCK.lock();
        if replacement.is_ok() || clock.thread_running {
            return;
        }
        clock.thread_running = true;
    }
}

impl Drop for AktorAfter {
    fn drop(&mut self) {
        let mut clock = CLOCK.lock();
        let cancelled = clock.waiting.remove(&self.at);
        let last = clock.waiting.is_empty();
        drop(clock);

        if last {
            CHANGED.notify_one();
        }
        drop(cancelled);
    }
}

shows! {
    [] AktorAfter (after => runs_in: after.at.0.saturating_duration_since(Instant::now()));
}
