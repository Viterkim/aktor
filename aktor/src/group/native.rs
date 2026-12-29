use super::*;
use crate::{AktorFailureInput, AktorProcess, OwnerExit};
use er::*;

#[derive(Er)]
struct StartWatchdogErr;
pub fn watchdog(kill: &AktorKillSwitch) {
    if kill.control.process() == AktorProcess::KeepRunning {
        return;
    }
    let Some((deadline, grace)) = kill.deadline().zip(kill.grace()) else {
        return;
    };

    let callbacks = crate::report::callback_time(grace).saturating_mul(2);
    let watchdog_deadline = shutdown_deadline(deadline, callbacks) + crate::report::PRINT_TIMEOUT;
    let group = kill.clone();
    let watch = move || {
        std::thread::sleep(watchdog_deadline.saturating_duration_since(Instant::now()));
        if let Some(mut state) = group.control.state.try_lock() {
            let report = state.snapshot();
            let callback = state.callback_running;
            drop(state);
            missed_deadline(report, grace, callback);
        }
        terminate();
    };

    if let Err(error) = crate::impls::spawn_thread("aktor watchdog", Box::new(watch)) {
        kill.fail(AktorFailureInput::from_tree(er_new!(
            crate::AktorFailureSource::GroupDriver,
            er_new!(StartWatchdogErr, error)
        )));
    }
}

#[derive(Er)]
struct ShutdownDeadlineReached {
    grace: Duration,
    still_open: Vec<String>,
}

fn missed_deadline(report: CloseRecord, grace: Duration, callback_running: bool) {
    let missed = crate::report::LateFailure::text(move || {
        let still_open = report.hanging();
        let mut error = er_new!(ShutdownDeadlineReached { grace, still_open });
        if callback_running {
            error = error.er_add("Shutdown callback is still running");
        }
        if report.failed() {
            error = error.er_add(crate::report::summary(&report));
        }
        crate::report::text(error.er_snapshot())
    });

    // Never print here. A blocked stderr would prevent the kill.
    missed.queue();
}

pub async fn exit(kill: &AktorKillSwitch) -> ! {
    let deadline = kill
        .grace()
        .map(|_| Instant::now() + crate::report::FINAL_GRACE);

    let main_deadline = Instant::now() + crate::report::FINAL_GRACE;
    while !kill.control.main_waits.load(Ordering::Acquire) && Instant::now() < main_deadline {
        super::shutdown::timer(Duration::from_millis(1)).await;
    }

    let failed = loop {
        if let Some(failures) = kill.control.failures.get() {
            failures.flush(deadline).await;
        }
        let print_deadline =
            deadline.unwrap_or_else(|| Instant::now() + crate::report::FINAL_GRACE);
        crate::report::flush_late(print_deadline).await;
        let printed = crate::report::print_before_exit();

        // Check for new reports under the same lock as the exit code.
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
    crate::report::print_before_exit();

    #[cfg(unix)]
    {
        use rustix::process::{Signal, getpid, kill_process};

        // A stuck abort handler cannot catch SIGKILL.
        let _ = kill_process(getpid(), Signal::KILL);
    }
    std::process::abort();
}

impl OwnerOutcome {
    pub fn after_thread_join(&mut self, kill: &AktorKillSwitch) {
        let actor = kill.actor_id();
        let running = kill.control.lock().running.contains(&actor);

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
    pub(crate) fn track_thread(&self) -> ThreadLife {
        self.control.lock().running.push(self.actor_id());

        ThreadLife { kill: self.clone() }
    }
}

#[cfg(aktor_dedicated)]
impl ThreadLife {
    pub fn reap<T: Send + 'static>(self, thread: std::thread::JoinHandle<T>) {
        let kill = self.kill.clone();

        let join = move || {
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

        // Always join. `is_finished()` can be true during thread local destruction.
        if let Err(error) = start_reaper(join) {
            kill.fail(AktorFailureInput::from_tree(er_new!(
                crate::AktorFailureSource::GroupDriver,
                error
            )));
        }
    }
}

#[cfg(aktor_dedicated)]
struct Reapers {
    joins: Vec<Box<dyn FnOnce() + Send>>,
    idle: bool,
}

#[cfg(aktor_dedicated)]
static REAPERS: Mutex<Reapers> = Mutex::new(Reapers {
    joins: Vec::new(),
    idle: false,
});
#[cfg(aktor_dedicated)]
static READY: parking_lot::Condvar = parking_lot::Condvar::new();

#[cfg(aktor_dedicated)]
#[derive(Er)]
pub struct StartReaperErr;
#[cfg(aktor_dedicated)]
pub fn start_reaper(join: impl FnOnce() + Send + 'static) -> ErResult<(), StartReaperErr> {
    // Queue the join first. A failed spawn drops its closure.
    let join = Box::new(join);
    let mut reapers = REAPERS.lock();
    reapers.joins.push(join);

    #[cfg(test)]
    crate::executor::check_spawn("aktor thread reaper").er(())?;
    if reapers.idle {
        reapers.idle = false;
        READY.notify_one();
        return Ok(());
    }
    drop(reapers);

    crate::impls::spawn_thread("aktor thread reaper", Box::new(reap)).er(())
}

#[cfg(aktor_dedicated)]
fn reap() {
    let mut reapers = REAPERS.lock();
    loop {
        while let Some(join) = reapers.joins.pop() {
            drop(reapers);
            join();
            reapers = REAPERS.lock();
        }

        if reapers.idle {
            return;
        }
        reapers.idle = true;
        READY.wait(&mut reapers);
    }
}

impl Drop for ThreadLife {
    fn drop(&mut self) {
        let actor = self.kill.actor_id();
        let mut state = self.kill.control.lock();
        state.running.retain(|id| *id != actor);

        drop(state);
        self.kill.unregister_finished_runner();
    }
}

#[cfg(all(test, aktor_dedicated))]
mod tests {
    use super::*;
    use crate::{
        AktorAppSetup, AktorAtStop, AktorGone, AktorIfItEnds, AktorLimit, AktorReturn, AktorStops,
        AktorThreadKind, AktorThreadSetup, AktorWaited, aktor_app, aktor_block_for, aktor_block_on,
        aktor_thread, executor::FAIL_SPAWN,
    };
    use std::{cell::Cell, sync::mpsc};

    #[test]
    fn rejected_reaper_leaves_owner_running() -> ErTest {
        let group = AktorGroup::with_grace(Duration::from_secs(1));
        let kill = group.killswitch();
        let life = kill.track_thread();
        let (_release, blocked) = mpsc::channel::<()>();
        let owner = crate::listener::Dedicated::spawn(
            "blocked".into(),
            Some(life),
            crate::group::watch::channel(false).1,
            move || Some(blocked.recv()),
        )?;
        let (dropped, returned) = mpsc::channel();

        let caller = std::thread::spawn(move || {
            FAIL_SPAWN.set(Some("aktor thread reaper"));
            drop(owner);
            dropped.send(())
        });
        returned.recv_timeout(Duration::from_secs(2))?;
        caller.join().unwrap()?;

        let state = kill.control.lock();
        assert_eq!(state.running.len(), 1);
        let report = state.report.snapshot().to_string();
        assert_eq!(report.matches("injected scheduling failure").count(), 1);
        Ok(())
    }

    #[test]
    fn rejected_reaper_keeps_the_join() -> ErTest {
        struct Driver(mpsc::Sender<()>, mpsc::Receiver<()>);
        impl Drop for Driver {
            fn drop(&mut self) {
                if self.0.send(()).is_ok() {
                    let _ = self.1.recv();
                }
            }
        }
        thread_local!(static DRIVER: Cell<Option<Driver>> = const { Cell::new(None) });

        let app = aktor_app(AktorAppSetup {
            on_failure: Box::new(|_| {}),
            on_close: Box::new(|_| {}),
            grace: AktorLimit::For(Duration::ZERO),
            process: AktorProcess::KeepRunning,
        });
        let setup = AktorThreadSetup {
            name: "graphics".into(),
            kind: AktorThreadKind::Std,
            stops: AktorStops::OnlyWithOwner,
            if_it_ends: AktorIfItEnds::OwnerGoesOn,
            at_stop: AktorAtStop::MustFinish,
        };
        let (release, blocked) = mpsc::channel();
        let (leaving, dropping) = mpsc::channel();
        let body = move |_| {
            DRIVER.set(Some(Driver(leaving, blocked)));
            FAIL_SPAWN.set(Some("aktor thread reaper"));
        };
        let mut graphics = aktor_thread(&app, setup, body, AktorReturn);
        let limit = Duration::from_secs(2);
        dropping.recv_timeout(limit)?;

        assert!(graphics.answer.try_take().is_none());
        let closed = aktor_block_for(limit, graphics.handle.close_now());
        assert_eq!(closed, AktorWaited::Ready(AktorGone::StillRunning));

        drop(release);
        start_reaper(|| {})?;
        let answer = aktor_block_for(limit, graphics.answer);
        assert_eq!(answer, AktorWaited::Ready(Ok(())));

        aktor_block_on(app.close_now()).er_test()?;
        Ok(())
    }
}
