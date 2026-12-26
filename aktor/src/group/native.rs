use super::*;
use crate::AktorFailureInput;
use crate::AktorProcess;
use crate::OwnerExit;
use er::*;
#[cfg(aktor_dedicated)]
use std::sync::mpsc::{SendError, Sender, channel};

struct Watchdog {
    watched: Mutex<Watched>,
    wake: parking_lot::Condvar,
}

struct Watched {
    groups: Vec<Watch>,
    poked: bool,
    started: bool,
}

#[derive(Clone)]
struct Watch {
    kill: AktorKillSwitch,
    active: bool,
    reported: bool,
}

static WATCHDOG: Watchdog = Watchdog {
    watched: Mutex::new(Watched {
        groups: Vec::new(),
        poked: false,
        started: false,
    }),
    wake: parking_lot::Condvar::new(),
};

fn watched() -> crate::lock::MutexGuard<'static, Watched> {
    WATCHDOG.watched.lock()
}

pub fn poke(kill: &AktorKillSwitch) {
    match kill.control.process() {
        AktorProcess::KeepRunning => return,
        AktorProcess::Exit => {}
    }

    let mut watched = watched();

    if watched.groups.is_empty() {
        return;
    }

    watched.poked = true;
    if !watched.started {
        watched.started = start_watchdog().is_ok();
    }
    drop(watched);
    WATCHDOG.wake.notify_all();
}

#[derive(Er)]
struct StartWatchdogErr;
fn start_watchdog() -> ErResult<(), StartWatchdogErr> {
    crate::impls::spawn_thread("aktor watchdog", Box::new(watch)).er(())
}

pub fn watchdog(kill: &AktorKillSwitch) {
    match kill.control.process() {
        AktorProcess::KeepRunning => return,
        AktorProcess::Exit => {}
    }

    let started = {
        let mut watched = watched();

        watched.groups.push(Watch {
            kill: kill.clone(),
            active: true,
            reported: false,
        });
        watched.poked = true;

        let started = match watched.started {
            true => Ok(()),
            false => start_watchdog(),
        };

        watched.started = started.is_ok();
        started
    };

    WATCHDOG.wake.notify_all();

    if let Err(error) = started {
        kill.fail(AktorFailureInput::from_tree(er_new!(
            crate::AktorFailureSource::GroupDriver,
            error
        )));
    }
}

fn watch() {
    let mut watched = watched();

    loop {
        // Somebody can call `poke` with a group locked, so locking a group while we hold `watched` can deadlock.
        watched.poked = false;
        let mut groups = watched.groups.clone();
        drop(watched);

        let mut next: Option<Instant> = None;

        for group in &mut groups {
            if let Some(at) = group.check() {
                next = Some(next.map_or(at, |next| next.min(at)));
            }
        }

        watched = self::watched();
        // The zip lines up because only this thread removes watches, new ones get pushed behind the ones we cloned.
        for (watch, stepped) in watched.groups.iter_mut().zip(&groups) {
            watch.active = stepped.active;
            watch.reported = stepped.reported;
        }
        watched.groups.retain(|watch| watch.active);
        drop(watched);
        drop(groups);

        watched = self::watched();
        if watched.poked {
            continue;
        }

        match next {
            Some(at) => {
                let remaining = at.saturating_duration_since(Instant::now());
                WATCHDOG.wake.wait_for(&mut watched, remaining);
            }
            None => WATCHDOG.wake.wait(&mut watched),
        }
    }
}

#[derive(Er)]
struct ShutdownDeadlineReached {
    grace: Duration,
    still_open: Vec<String>,
}

impl Watch {
    fn check(&mut self) -> Option<Instant> {
        let control = &self.kill.control;
        let mut state = control.lock();

        if state.finished && !state.callback_running && state.only_left() {
            self.active = false;
            return None;
        }

        let deadline = state.deadline.unwrap_or_else(Instant::now);
        let now = Instant::now();

        let reserve = crate::report::reserve(control.grace);
        let reporting_at = deadline.checked_sub(reserve / 8).unwrap_or(deadline);
        if now < reporting_at {
            return Some(reporting_at);
        }

        let report = (!self.reported).then(|| state.snapshot());
        let callback_running = state.callback_running;
        drop(state);

        if let Some(report) = report {
            self.reported = true;
            missed_deadline(report, control.grace, callback_running);
        }
        if now >= deadline {
            terminate();
        }

        Some(deadline)
    }
}

fn missed_deadline(report: CloseRecord, grace: Duration, callback_running: bool) {
    let missed = crate::report::LateFailure::text(move || {
        let still_open = report
            .actors
            .iter()
            .filter(|actor| match actor.retirement() {
                Some(exit) => !exit.settled(),
                None => false,
            })
            .map(|actor| actor.name.clone())
            .collect();
        let mut error = er_new!(ShutdownDeadlineReached { grace, still_open });
        if callback_running {
            error = error.er_add("Shutdown callback is still running");
        }
        if report.failed() {
            error = error.er_add(crate::report::summary(&report));
        }
        crate::report::text(error.er_snapshot())
    });

    // Never print it right here, a stderr that blocks would block the kill.
    missed.queue();
}

pub async fn exit(kill: &AktorKillSwitch) -> ! {
    let until = Instant::now() + crate::report::reserve(kill.control.grace);

    // When a crash or Ctrl+C closed the app, `main` can be on its way to `close_with` with an error of its own.
    while !kill.control.main_waits.load(Ordering::Acquire) && Instant::now() < until {
        super::shutdown::timer(Duration::from_millis(1)).await;
    }

    let failed = loop {
        kill.told_before(until).await;
        crate::report::flush_late(until).await;
        let printed = crate::report::last_words();

        // Late failures are counted under this lock, so none of them gets into the exit code without being printed.
        let mut state = kill.control.lock();
        if state.aborting {
            drop(state);
            terminate();
        }
        if !printed || !crate::report::late_waiting() {
            break state.freeze_report().failed() || state.late_failure;
        }
    };
    std::process::exit(i32::from(failed));
}

pub fn terminate() -> ! {
    crate::report::last_words();

    #[cfg(unix)]
    {
        use rustix::process::{Signal, getpid, kill_process};

        // Even a stuck abort handler cannot catch SIGKILL.
        let _ = kill_process(getpid(), Signal::KILL);
    }
    std::process::abort();
}

impl OwnerOutcome {
    pub fn after_thread_join(&mut self, kill: &AktorKillSwitch) {
        let actor = kill.actor_id();
        let running = kill
            .control
            .lock()
            .running
            .iter()
            .any(|(id, _)| *id == actor);

        self.retirement = match (running, self.retirement) {
            (true, _) => OwnerExit::StillRunning,
            (false, OwnerExit::StillRunning) => OwnerExit::Terminated,
            (
                false,
                retirement @ (OwnerExit::Released
                | OwnerExit::Terminated
                | OwnerExit::EndNotStarted
                | OwnerExit::LeftRunningBeforeEnd
                | OwnerExit::LeftRunning),
            ) => retirement,
        };
    }
}

impl AktorKillSwitch {
    pub(crate) fn track_thread(&self, stuck: crate::AktorStuck) -> ThreadLife {
        self.control.lock().running.push((self.actor_id(), stuck));

        ThreadLife {
            kill: self.clone(),
            armed: true,
        }
    }
}

impl State {
    pub fn only_left(&self) -> bool {
        let actors = self.running.iter().all(|(_, stuck)| match stuck {
            crate::AktorStuck::Leave => true,
            crate::AktorStuck::Cancel => false,
        });
        #[cfg(aktor_works)]
        let works = self
            .works
            .values()
            .all(|work| work.is_gone() || work.cant_wait());
        #[cfg(not(aktor_works))]
        let works = true;

        actors && works
    }
}

#[cfg(aktor_dedicated)]
impl ThreadLife {
    pub fn reap<T: Send + 'static>(mut self, thread: std::thread::JoinHandle<T>) {
        let kill = self.kill.clone();

        // When the reaper can't start, the thread goes on alone. So only a finished join can retire it.
        self.armed = false;
        let join = move || {
            self.armed = true;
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

        // Always join, even `is_finished()` can be true while a thread local destructor is still running.
        if let Err(error) = start_reaper(join) {
            kill.fail(AktorFailureInput::from_tree(er_new!(
                crate::AktorFailureSource::GroupDriver,
                error
            )));
        }
    }
}

#[cfg(aktor_dedicated)]
type Join = Box<dyn FnOnce() + Send>;

#[cfg(aktor_dedicated)]
#[derive(Er)]
pub struct StartReaperErr;
#[cfg(aktor_dedicated)]
pub fn start_reaper(join: impl FnOnce() + Send + 'static) -> ErResult<(), StartReaperErr> {
    static IDLE: Mutex<Option<Sender<Join>>> = Mutex::new(None);

    #[cfg(test)]
    crate::executor::check_spawn("aktor thread reaper").er(())?;
    let mut join: Join = Box::new(join);
    if let Some(idle) = IDLE.lock().take() {
        match idle.send(join) {
            Ok(()) => return Ok(()),
            Err(SendError(back)) => join = back,
        }
    }

    let (idle, joins) = channel::<Join>();
    let reap = move || {
        let mut next = Some(join);
        while let Some(join) = next {
            join();
            {
                let mut waiting = IDLE.lock();
                if waiting.is_some() {
                    return;
                }
                *waiting = Some(idle.clone());
            }
            next = joins.recv().ok();
        }
    };
    crate::impls::spawn_thread("aktor thread reaper", Box::new(reap)).er(())
}

impl Drop for ThreadLife {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }

        let actor = self.kill.actor_id();
        let mut state = self.kill.control.lock();
        state.running.retain(|(id, _)| *id != actor);

        drop(state);
        self.kill.one_is_out();
        poke(&self.kill);
    }
}

#[cfg(all(test, aktor_dedicated))]
mod tests {
    use super::*;

    #[test]
    fn rejected_reaper_leaves_owner_running() -> ErTest {
        let group = AktorGroup::with_grace(Duration::from_secs(1));
        let kill = group.killswitch();
        let life = kill.track_thread(crate::AktorStuck::Leave);
        let (release, blocked) = std::sync::mpsc::channel::<()>();
        let owner = crate::listener::Dedicated::spawn(
            "blocked".into(),
            Some(life),
            crate::group::watch::channel(false).1,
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
