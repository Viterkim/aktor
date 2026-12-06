use super::*;
use crate::AktorFailureInput;
use crate::AktorProcess;
#[cfg(any(feature = "tokio", feature = "std_thread"))]
use crate::OwnerExit;
use er::*;

struct Watchdog {
    watched: std::sync::Mutex<Watched>,
    wake: std::sync::Condvar,
}

struct Watched {
    groups: Vec<Watch>,
    poked: bool,
    started: bool,
}

#[derive(Clone)]
struct Watch {
    kill: AktorKillSwitch,
    guarding: bool,
    reporting: bool,
}

static WATCHDOG: Watchdog = Watchdog {
    watched: std::sync::Mutex::new(Watched {
        groups: Vec::new(),
        poked: false,
        started: false,
    }),
    wake: std::sync::Condvar::new(),
};

fn watched() -> std::sync::MutexGuard<'static, Watched> {
    WATCHDOG
        .watched
        .lock()
        .unwrap_or_else(|error| error.into_inner())
}

pub fn poke() {
    let mut watched = watched();

    if watched.groups.is_empty() {
        return;
    }

    watched.poked = true;
    drop(watched);
    WATCHDOG.wake.notify_all();
}

#[derive(Er)]
struct StartWatchdogErr;
fn start_watchdog() -> ErResult<(), StartWatchdogErr> {
    std::thread::Builder::new()
        .name("aktor watchdog".into())
        .spawn(watch)
        .map(drop)
        .er(())
}

pub fn watchdog(kill: &AktorKillSwitch) {
    let started = {
        let mut watched = watched();

        watched.groups.push(Watch {
            kill: kill.clone(),
            guarding: true,
            reporting: match kill.control.process {
                AktorProcess::End => true,
                AktorProcess::KeepRunning => false,
            },
        });
        watched.poked = true;

        let started = match watched.started {
            true => Ok(()),
            false => start_watchdog(),
        };

        match started {
            Ok(()) => watched.started = true,
            Err(_) => drop(watched.groups.pop()),
        }

        started
    };

    WATCHDOG.wake.notify_all();

    let Err(error) = started else {
        return;
    };

    kill.fail(AktorFailureInput::from_tree(er_new!(
        crate::AktorFailureSource::GroupDriver,
        error
    )));
    let (report, deadline) = {
        let mut state = kill.control.lock();
        (state.snapshot(), state.deadline)
    };

    if kill.control.process == AktorProcess::End {
        let printing = print_report(move || report);
        // If the printer can't start, writing to stderr here could block the kill.
        if let Ok(printed) = printing {
            let remaining = deadline.map_or(Duration::ZERO, |at| {
                at.saturating_duration_since(Instant::now())
            });
            let _ = printed.recv_timeout(remaining.min(crate::report::reserve(kill.control.grace)));
        }
        terminate();
    }
}

fn watch() {
    let mut watched = watched();

    loop {
        // Drop watched before locking any group, since groups can poke the watchdog under their own lock.
        watched.poked = false;
        let mut groups = watched.groups.clone();
        drop(watched);

        let mut next: Option<Instant> = None;

        for group in &mut groups {
            for (active, step) in [
                (
                    &mut group.guarding,
                    guard as fn(&AktorKillSwitch) -> Option<Instant>,
                ),
                (&mut group.reporting, report),
            ] {
                if !*active {
                    continue;
                }

                match step(&group.kill) {
                    Some(at) => next = Some(next.map_or(at, |next| next.min(at))),
                    None => *active = false,
                }
            }
        }

        watched = self::watched();
        // Only this thread removes watches. New registrations follow the prefix we scanned.
        for (watch, stepped) in watched.groups.iter_mut().zip(&groups) {
            watch.guarding = stepped.guarding;
            watch.reporting = stepped.reporting;
        }
        watched
            .groups
            .retain(|watch| watch.guarding || watch.reporting);
        drop(watched);
        drop(groups);

        watched = self::watched();
        if watched.poked {
            continue;
        }

        watched = match next {
            Some(at) => {
                let remaining = at.saturating_duration_since(Instant::now());

                WATCHDOG
                    .wake
                    .wait_timeout(watched, remaining)
                    .unwrap_or_else(|error| error.into_inner())
                    .0
            }
            None => WATCHDOG
                .wake
                .wait(watched)
                .unwrap_or_else(|error| error.into_inner()),
        };
    }
}

fn guard(kill: &AktorKillSwitch) -> Option<Instant> {
    let control = &kill.control;
    let state = control.lock();

    if settled(&state)
        || (control.process == AktorProcess::KeepRunning
            && state.finished
            && !state.callback_running)
    {
        return None;
    }

    let deadline = state.watchdog_deadline(control.process, control.grace);

    if Instant::now() < deadline {
        return Some(deadline);
    }

    if control.process == AktorProcess::End {
        drop(state);
        terminate();
    }

    drop(state);
    None
}

#[derive(Er)]
struct ShutdownDeadlineReached;

fn report(kill: &AktorKillSwitch) -> Option<Instant> {
    let reserve = crate::report::reserve(kill.control.grace);
    let mut state = kill.control.lock();

    if settled(&state) {
        return None;
    }

    let deadline = state.watchdog_deadline(AktorProcess::End, kill.control.grace);
    let reporting_at = deadline.checked_sub(reserve / 8).unwrap_or(deadline);

    if Instant::now() < reporting_at {
        return Some(reporting_at);
    }

    let report = state.snapshot();
    // A close past the hard deadline kills right after `on_close` had its window.
    let callback_running = state.callback_running || state.aborting;

    drop(state);

    // Ignore spawn errors, writing to stderr here could block the kill.
    let _ = print_report(move || {
        let mut error: ErTree<_> = ShutdownDeadlineReached.into();
        if callback_running {
            error = error.er_add("Shutdown callback is still running");
        }
        if report.failed() {
            error = error.er_add(crate::report::summary(&report, None));
        }
        error.er_report()
    });
    None
}

#[derive(Er)]
struct PrintReportErr;
fn print_report<T: core::fmt::Display>(
    render: impl FnOnce() -> T + Send + 'static,
) -> ErResult<std::sync::mpsc::Receiver<()>, PrintReportErr> {
    let (done, printed) = std::sync::mpsc::channel();

    // Someone else can hold stderr. Printing here would keep the watchdog from the kill.
    std::thread::Builder::new()
        .name("aktor shutdown report".into())
        .spawn(move || {
            use std::io::Write;
            let report = render();
            if writeln!(std::io::stderr(), "{report}").is_err() {
                return;
            }
            let _ = done.send(());
        })
        .er(())?;

    Ok(printed)
}

fn settled(state: &State) -> bool {
    (state.observer == Observer::RolledBack || (state.finished && !state.callback_running))
        && state.only_left()
}

pub fn exit(kill: &AktorKillSwitch) -> ! {
    crate::report::flush_late(crate::report::reserve(kill.control.grace));

    let failed = {
        let mut state = kill.control.lock();
        state.freeze_report().failed() || state.late_failure
    };
    std::process::exit(i32::from(failed));
}

pub fn terminate() -> ! {
    #[cfg(unix)]
    {
        use rustix::process::{Signal, getpid, kill_process};

        // Even a stuck abort handler cannot catch SIGKILL.
        if kill_process(getpid(), Signal::KILL).is_err() {
            std::process::abort();
        }
    }
    std::process::abort();
}

#[cfg(any(feature = "tokio", feature = "std_thread"))]
impl OwnerOutcome {
    pub fn after_thread_join(&mut self, kill: &AktorKillSwitch) {
        let actor = kill.actor_id();
        let running = kill
            .control
            .lock()
            .running
            .iter()
            .any(|(id, _, _)| *id == actor);

        self.retirement = match (running, self.retirement) {
            (true, _) => OwnerExit::StillRunning,
            (false, OwnerExit::StillRunning) => OwnerExit::Terminated,
            (
                false,
                retirement @ (OwnerExit::Released
                | OwnerExit::Terminated
                | OwnerExit::EndNotStarted
                | OwnerExit::LeftRunning),
            ) => retirement,
        };
    }
}

impl AktorKillSwitch {
    pub(crate) fn track_thread(&self, name: String, stuck: crate::AktorStuck) -> ThreadLife {
        let name = Arc::new(name);

        self.control
            .lock()
            .running
            .push((self.actor_id(), name.clone(), stuck));
        ThreadLife {
            kill: self.clone(),
            name: Some(name),
        }
    }
}

impl State {
    fn watchdog_deadline(&self, process: AktorProcess, grace: Duration) -> Instant {
        let deadline = self.deadline.unwrap_or_else(Instant::now);
        match process {
            AktorProcess::End => {
                let cut = self
                    .hard_deadline
                    .map_or(deadline, |hard| hard.min(deadline));

                shutdown_deadline(cut, crate::report::callback_budget(grace))
            }
            AktorProcess::KeepRunning => deadline,
        }
    }

    pub fn only_left(&self) -> bool {
        self.running
            .iter()
            .all(|(_, _, stuck)| *stuck == crate::AktorStuck::Leave)
    }
}

#[cfg(aktor_dedicated)]
impl ThreadLife {
    pub fn reap<T: Send + 'static>(mut self, thread: std::thread::JoinHandle<T>) {
        let kill = self.kill.clone();

        // A failed spawn detaches the thread, so only a finished join can retire it.
        let name = self.name.take();
        let join = move || {
            self.name = name;
            match thread.join() {
                Ok(state) => {
                    super::shutdown::contain_drop(
                        state,
                        &self.kill,
                        crate::AktorFailureSource::GroupDriver,
                    );
                }
                Err(payload) => self.kill.driver_panicked(payload),
            }
            drop(self);
        };

        // Even `is_finished()` can be true while a thread local destructor is still running.
        if let Err(error) = start_reaper(join) {
            kill.fail(AktorFailureInput::from_tree(er_new!(
                crate::AktorFailureSource::GroupDriver,
                error
            )));
        }
    }
}

#[cfg(aktor_dedicated)]
#[derive(Er)]
struct StartReaperErr;
#[cfg(aktor_dedicated)]
fn start_reaper(join: impl FnOnce() + Send + 'static) -> ErResult<(), StartReaperErr> {
    #[cfg(test)]
    crate::executor::check_spawn("aktor thread reaper").er(())?;
    std::thread::Builder::new()
        .name("aktor thread reaper".into())
        .spawn(join)
        .map(drop)
        .er(())
}

impl Drop for ThreadLife {
    fn drop(&mut self) {
        let Some(name) = self.name.take() else { return };
        let mut state = self.kill.control.lock();

        state
            .running
            .retain(|(_, running, _)| !Arc::ptr_eq(running, &name));

        drop(state);
        poke();
    }
}

#[cfg(all(test, aktor_dedicated))]
mod tests {
    use super::*;

    #[test]
    fn rejected_reaper_leaves_owner_running() -> ErTest {
        let group = AktorGroup::with_grace(Duration::from_secs(1));
        let kill = group.killswitch();
        let life = kill.track_thread("blocked".into(), crate::AktorStuck::Leave);
        let (release, blocked) = std::sync::mpsc::channel::<()>();
        let owner = crate::listener::Dedicated::spawn(
            "blocked".into(),
            Some(life),
            tokio::sync::watch::channel(false).1,
            move || Some(blocked.recv()),
        )?;
        let (dropped, returned) = std::sync::mpsc::channel();

        let caller = std::thread::spawn(move || {
            crate::executor::FAIL_SPAWN.with(|setting| setting.set(Some("aktor thread reaper")));
            drop(owner);
            dropped.send(())
        });
        let result = returned.recv_timeout(Duration::from_secs(2));
        drop(release);
        caller.join().unwrap()?;
        result?;

        let state = kill.control.lock();
        assert_eq!(state.running.len(), 1);
        assert_eq!(
            state
                .report
                .snapshot()
                .to_string()
                .matches("injected scheduling failure")
                .count(),
            1
        );
        Ok(())
    }
}
