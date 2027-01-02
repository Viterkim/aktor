use super::{Duration, Instant, WeakKill, shutdown_deadline};
use crate::{
    AktorApp, AktorBell, AktorOwner, AktorRunning,
    impls::spawn_thread,
    lock::lock,
    panic::{caught, lines},
    report::print_late,
};

/// Warn once per actor, job, thread or task that hasn't stopped within `after`, including in runners.
pub fn aktor_on_slow_stop(
    app: &AktorApp,
    after: Duration,
    warn: impl FnMut(AktorRunning) + Send + 'static,
) {
    let app = app.owner().app();
    let bell = AktorBell::new();
    let watchers = app.control.slow.get_or_init(Default::default);
    lock(watchers).push(bell.ringer());

    for runner in app.control.lock().runners.values() {
        runner.control.slow.get_or_init(|| watchers.clone());
    }

    let app = app.downgrade();
    let run = move || watch(app, bell, after, warn);
    if let Err(error) = spawn_thread("aktor slow stops", Box::new(run)) {
        print_late("Aktor: couldn't watch for slow stops", &error.to_string());
    }
}

fn watch(app: WeakKill, mut bell: AktorBell, after: Duration, mut warn: impl FnMut(AktorRunning)) {
    let mut last_scan = None;
    while let Some(owner) = app.upgrade().filter(|owner| !owner.is_closed()) {
        // Read the clock first so a stop during `running_now` still counts next time.
        let now = Instant::now();
        let running = owner.running_now();
        drop(owner);

        let mut next = None::<Instant>;
        for work in running {
            let Some(requested) = work.stopping else {
                continue;
            };

            let due = shutdown_deadline(requested, after);
            if due >= now {
                next = Some(next.map_or(due, |earlier| earlier.min(due)));
                continue;
            }
            if last_scan.is_some_and(|last| due < last) {
                continue;
            }

            if app.upgrade().is_none_or(|app| app.is_closed()) {
                return;
            }
            if let Err(panics) = caught(|| warn(work)) {
                print_late(
                    "Aktor: `aktor_on_slow_stop` callback panicked",
                    &lines(&panics),
                );
            }
        }
        last_scan = Some(now);

        if let Some(deadline) = next {
            let _ = bell.wait_until(deadline);
        } else {
            let _ = bell.wait();
        }
    }
}
