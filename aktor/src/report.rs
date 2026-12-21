#[cfg(all(aktor_dedicated, any(aktor_shared_group, feature = "local")))]
use crate::below;
#[cfg(any(aktor_shared_group, feature = "local"))]
use crate::{AktorFailure, AktorFailureSource, AktorSetupError};
#[cfg(any(aktor_shared_group, feature = "local"))]
use alloc::{string::String, vec::Vec};
#[cfg(any(aktor_shared_group, feature = "local"))]
use er::*;

#[cfg(any(aktor_shared_group, feature = "local"))]
#[cfg_attr(feature = "transport", derive(pakke::Pak))]
#[derive(Clone, Copy, PartialEq, Eq, Er)]
pub enum AktorStartReason {
    Init,
    Stopping,
    NotStarted,
    NoRuntime,
    DriverFailed,
    SpawnFailed,
    OwnerGone,
    WorkerHandshake,
    InvalidSetup(AktorSetupError),
}

#[cfg(any(aktor_shared_group, feature = "local"))]
pub struct AktorFailureInput(pub(crate) ErTree<AktorFailureSource<()>>);

#[cfg(any(aktor_dedicated, feature = "bevy", feature = "local"))]
pub use pushes::{PushWatch, Stuck, piled_up};

#[cfg(any(aktor_dedicated, feature = "bevy", feature = "local"))]
mod pushes {
    use crate::AktorOperation;
    use core::time::Duration;
    use er::*;
    #[cfg(any(aktor_dedicated, feature = "bevy", aktor_cross_core))]
    use portable_atomic::{AtomicBool, Ordering};

    #[cfg(aktor_browser)]
    use crate::group::Instant;
    #[cfg(all(
        feature = "embassy",
        not(aktor_browser),
        any(not(feature = "std"), target_family = "wasm")
    ))]
    use embassy_time::Instant;
    #[cfg(all(feature = "std", not(target_family = "wasm")))]
    use std::time::Instant;
    #[cfg(all(
        not(feature = "embassy"),
        not(aktor_shared_group),
        any(not(feature = "std"), target_family = "wasm")
    ))]
    type Instant = alloc::boxed::Box<dyn Fn() -> bool>;

    #[derive(Clone, Copy, Er)]
    pub struct Stuck {
        waiting: usize,
        running: Option<AktorOperation>,
        no_progress_for_at_least: Duration,
    }

    // A smaller capacity means callers wait sooner. It shouldn't make a slow actor count as stuck.
    pub fn piled_up(waiting: usize, capacity: usize) -> bool {
        waiting > capacity.max(64)
    }

    #[derive(Default)]
    pub struct PushWatch {
        pub running: Option<AktorOperation>,
        since: Option<Instant>,
    }
    impl PushWatch {
        pub fn finished(&mut self) {
            self.since = None;
            self.running = None;
        }

        #[cfg(any(aktor_dedicated, feature = "bevy", aktor_cross_core))]
        pub fn refresh(&mut self, completed: &AtomicBool) -> bool {
            // The queue lock keeps the next call from starting between this load and store.
            if !completed.load(Ordering::Acquire) {
                return false;
            }

            self.finished();
            completed.store(false, Ordering::Relaxed);
            true
        }

        #[cfg(any(aktor_dedicated, feature = "bevy", aktor_cross_core))]
        pub fn pushed_shared(
            &mut self,
            waiting: usize,
            grace: Duration,
            completed: &AtomicBool,
        ) -> Option<Stuck> {
            self.refresh(completed);
            let stuck = self.pushed(waiting, grace)?;

            // The pushing thread can sleep past grace while the call finishes.
            if self.refresh(completed) {
                return self.pushed(waiting, grace);
            }
            Some(stuck)
        }

        pub fn pushed(
            &mut self,
            waiting: usize,
            grace: Duration,
            #[cfg(all(
                not(feature = "embassy"),
                not(aktor_shared_group),
                any(not(feature = "std"), target_family = "wasm")
            ))]
            group: &crate::local::StopSignal,
        ) -> Option<Stuck> {
            #[cfg(any(
                feature = "embassy",
                aktor_shared_group,
                all(feature = "std", not(target_family = "wasm"))
            ))]
            let elapsed = {
                let now = Instant::now();
                let since = self.since.get_or_insert(now);
                let elapsed = now.saturating_duration_since(*since);
                #[cfg(all(
                    feature = "embassy",
                    not(aktor_browser),
                    any(not(feature = "std"), target_family = "wasm")
                ))]
                let elapsed = Duration::from(elapsed);

                if elapsed <= grace {
                    return None;
                }
                elapsed
            };
            #[cfg(all(
                not(feature = "embassy"),
                not(aktor_shared_group),
                any(not(feature = "std"), target_family = "wasm")
            ))]
            let elapsed = {
                let Some(expired) = &self.since else {
                    self.since = Some(group.past_grace(grace));
                    return None;
                };
                if !expired() {
                    return None;
                }
                grace
            };

            Some(Stuck {
                waiting,
                running: self.running,
                no_progress_for_at_least: elapsed,
            })
        }
    }
}

#[cfg(all(aktor_stopping, not(aktor_host_producer)))]
pub use calls::LateCalls;

#[cfg(all(aktor_stopping, not(aktor_host_producer)))]
mod calls {
    #[cfg(aktor_browser)]
    use crate::group::Instant;
    use crate::{
        AktorOperation,
        lock::{Mutex, lock},
    };
    use core::panic::Location;
    use std::collections::BTreeSet;
    #[cfg(not(aktor_browser))]
    use std::{io::Write, time::Instant};

    #[derive(Default)]
    struct State {
        closed: Option<Instant>,
        warned: BTreeSet<&'static Location<'static>>,
    }

    #[derive(Default)]
    pub struct LateCalls(Mutex<State>);
    impl LateCalls {
        pub fn finish(&self) {
            let now = Instant::now();
            lock(&self.0).closed.get_or_insert(now);
        }

        pub fn warn(&self, name: &str, operation: AktorOperation) {
            let mut state = lock(&self.0);
            let Some(closed) = state.closed else {
                return;
            };
            let caller = operation.caller;
            if !state.warned.insert(caller) {
                return;
            }
            drop(state);

            let seconds = Instant::now().saturating_duration_since(closed).as_secs();
            let function = operation
                .name
                .rsplit_once("::")
                .map_or(operation.name, |(_, name)| name);
            let message = format!(
                "{name} is closed. {function} was called {seconds} s after that and will wait forever ({}:{})",
                caller.file(),
                caller.line()
            );

            #[cfg(not(aktor_browser))]
            drop(writeln!(std::io::stderr(), "{message}"));
            #[cfg(aktor_browser)]
            console_warn(&message);
        }
    }

    #[cfg(aktor_browser)]
    #[wasm_bindgen::prelude::wasm_bindgen]
    extern "C" {
        #[wasm_bindgen(js_namespace = console, js_name = warn)]
        fn console_warn(message: &str);
    }
}

#[cfg(all(
    any(aktor_shared_group, feature = "local"),
    feature = "std",
    not(target_family = "wasm")
))]
mod late {
    use crate::{AktorFailure, lock::Mutex};
    use er::*;
    use std::{
        io::{self, Write},
        sync::{
            atomic::{AtomicUsize, Ordering},
            mpsc::{self, Receiver, SyncSender, TrySendError},
        },
        time::Duration,
    };

    static WRITER: Mutex<Option<SyncSender<AktorFailure>>> = Mutex::new(None);
    static DROPPED: AtomicUsize = AtomicUsize::new(0);
    static UNSTARTED: Mutex<Vec<ErTree<LateWriterErr>>> = Mutex::new(Vec::new());
    static QUEUED: AtomicUsize = AtomicUsize::new(0);

    pub fn report(failure: &AktorFailure) {
        send(&WRITER, &DROPPED, &UNSTARTED, &QUEUED, failure, || {
            let (sender, queue) = mpsc::sync_channel(64);
            crate::impls::spawn_thread("aktor late reports", Box::new(move || print(queue)))?;
            Ok(sender)
        });
    }

    #[cfg(aktor_dedicated)]
    pub async fn flush(bound: Duration) {
        use std::time::Instant;

        let deadline = Instant::now() + bound;
        while QUEUED.load(Ordering::Acquire) != 0 && Instant::now() < deadline {
            crate::group::shutdown::timer(Duration::from_millis(1)).await;
        }
    }

    #[derive(Er)]
    struct LateWriterErr;
    fn send(
        writer: &Mutex<Option<SyncSender<AktorFailure>>>,
        dropped: &AtomicUsize,
        unstarted: &Mutex<Vec<ErTree<LateWriterErr>>>,
        queued: &AtomicUsize,
        failure: &AktorFailure,
        start: impl FnOnce() -> io::Result<SyncSender<AktorFailure>>,
    ) {
        let Some(mut writer) = writer.try_lock() else {
            dropped.fetch_add(1, Ordering::Relaxed);
            return;
        };

        if writer.is_none() {
            match start() {
                Ok(sender) => *writer = Some(sender),
                Err(error) => {
                    unstarted.lock().push(er_new!(LateWriterErr, error));
                    dropped.fetch_add(1, Ordering::Relaxed);
                    return;
                }
            }
        }

        if let Some(sender) = writer.as_ref() {
            // The writer can print this and decrement the count before try_send even returns.
            queued.fetch_add(1, Ordering::AcqRel);
            match sender.try_send(failure.clone()) {
                Ok(()) => return,
                Err(TrySendError::Full(_)) => {}
                Err(TrySendError::Disconnected(_)) => *writer = None,
            }
            queued.fetch_sub(1, Ordering::AcqRel);
        }
        dropped.fetch_add(1, Ordering::Relaxed);
    }

    fn print(queue: Receiver<AktorFailure>) {
        loop {
            print_dropped(&DROPPED, &UNSTARTED, io::stderr());
            match queue.recv_timeout(Duration::from_secs(60)) {
                Ok(failure) => {
                    let report = failure.report();
                    if writeln!(io::stderr(), "{report}").is_err() {
                        DROPPED.fetch_add(1, Ordering::Relaxed);
                    }
                    QUEUED.fetch_sub(1, Ordering::AcqRel);
                }
                Err(mpsc::RecvTimeoutError::Disconnected) => return,
                Err(mpsc::RecvTimeoutError::Timeout) => {}
            }
        }
    }

    fn print_dropped(
        dropped: &AtomicUsize,
        unstarted: &Mutex<Vec<ErTree<LateWriterErr>>>,
        mut output: impl Write,
    ) {
        let count = dropped.load(Ordering::Relaxed);
        if count != 0 {
            let reports = if count == 1 { "report" } else { "reports" };
            if writeln!(output, "Aktor dropped {count} late failure {reports}").is_err() {
                return;
            }
            dropped.fetch_sub(count, Ordering::Relaxed);
        }

        let mut errors = core::mem::take(&mut *unstarted.lock());
        errors.retain(|error| writeln!(output, "{}", super::text(error.er_snapshot())).is_err());
        if !errors.is_empty() {
            unstarted.lock().extend(errors);
        }
    }

    #[cfg(test)]
    #[test]
    fn report_recovers() {
        let recorder = crate::Recorder::new(
            #[cfg(aktor_host_producer)]
            core::num::NonZeroU128::MIN,
        );
        let failure = recorder.failure_record(
            recorder.root,
            crate::AktorFailureInput::from_tree(er::er_new!(
                crate::AktorFailureSource::ShutdownCallback
            )),
        );
        let writer = Mutex::new(None);
        let dropped = AtomicUsize::new(0);
        let unstarted = Mutex::new(Vec::new());
        let queued = AtomicUsize::new(0);
        let (sender, queue) = mpsc::sync_channel(1);

        send(&writer, &dropped, &unstarted, &queued, &failure, || {
            Err(io::Error::other("spawn failed"))
        });
        send(&writer, &dropped, &unstarted, &queued, &failure, || {
            Ok(sender)
        });
        send(&writer, &dropped, &unstarted, &queued, &failure, || {
            panic!("already running")
        });
        queue.try_recv().unwrap();

        let mut output = Vec::new();
        print_dropped(&dropped, &unstarted, &mut output);
        let text = std::str::from_utf8(&output).unwrap();
        assert!(text.starts_with("Aktor dropped 2 late failure reports\n"));
        assert!(text.contains("spawn failed"));

        output.clear();
        print_dropped(&dropped, &unstarted, &mut output);
        assert!(output.is_empty());
    }
}

#[cfg(all(feature = "local", feature = "std"))]
pub fn report_late_panic(
    owner: Option<&(String, crate::AktorExecution)>,
    phase: crate::AktorPhase,
    payload: &Box<dyn core::any::Any + Send>,
) {
    let panic = crate::panic::panic_texts(payload);
    let report = match owner {
        Some((name, kind)) => {
            let source = AktorFailureSource::Actor {
                id: (),
                name: name.clone(),
                kind: *kind,
                phase,
            };
            text(er_new!(source, panic).er_snapshot())
        }
        None => text(er_new!(phase, panic).er_snapshot()),
    };

    let heading = "Aktor: panic after the actor finished";
    #[cfg(not(all(aktor_shared_group, target_family = "wasm")))]
    {
        use std::io::Write;
        drop(writeln!(std::io::stderr(), "{heading}\n{report}"));
    }
    #[cfg(all(aktor_shared_group, target_family = "wasm"))]
    {
        #[wasm_bindgen::prelude::wasm_bindgen]
        extern "C" {
            #[wasm_bindgen(js_namespace = console, js_name = error)]
            fn console_error(message: &str);
        }

        console_error(&alloc::format!("{heading}\n{report}"));
    }
}

#[cfg(aktor_dedicated)]
pub use late::flush as flush_late;

#[cfg(all(aktor_shared_group, not(target_family = "wasm")))]
pub fn report_before_kill(failure: &crate::AktorFailure) {
    use std::io::Write;

    drop(writeln!(std::io::stderr(), "{}", failure.report()));
}

#[cfg(all(any(aktor_shared_group, feature = "local"), feature = "std"))]
pub fn report_after_callback(failure: &crate::AktorFailure) {
    #[cfg(not(target_family = "wasm"))]
    late::report(failure);

    #[cfg(all(target_family = "wasm", not(aktor_shared_group)))]
    {
        use std::io::Write;
        drop(writeln!(std::io::stderr(), "{}", failure.report()));
    }
    #[cfg(all(aktor_shared_group, target_family = "wasm"))]
    {
        #[wasm_bindgen::prelude::wasm_bindgen]
        extern "C" {
            #[wasm_bindgen(js_namespace = console, js_name = error)]
            fn console_error(message: &str);
        }

        console_error(&failure.report());
    }
}

#[cfg(any(aktor_shared_group, feature = "local"))]
pub fn in_aktor(file: &str) -> bool {
    let src = file!().len() - "report.rs".len();

    file.starts_with(&file!()[..src])
}

// Nobody can do anything with a line inside aktor, so those stay out of the text.
#[cfg(any(aktor_shared_group, feature = "local"))]
pub fn text(mut report: ErSnapshot) -> String {
    fn hide_lines(report: &mut ErSnapshot) {
        for row in &mut report.rows {
            match row {
                ErSnapshotRow::Error(entry) => {
                    entry.src_location.take_if(|line| in_aktor(&line.file));
                }
                ErSnapshotRow::Saved { saved, .. } => {
                    if let ErSavedKind::Snapshot(report) = &mut saved.kind {
                        hide_lines(report);
                    }
                }
            }
        }
    }

    hide_lines(&mut report);
    report.er_report()
}

#[cfg(all(any(aktor_shared_group, feature = "local"), target_has_atomic = "ptr"))]
pub(crate) type Stored<E> = ErSharedTree<E>;
#[cfg(all(
    any(aktor_shared_group, feature = "local"),
    not(target_has_atomic = "ptr")
))]
pub(crate) type Stored<E> = portable_atomic_util::Arc<ErTree<E>>;

#[cfg(any(feature = "local", aktor_dedicated))]
pub const SHUTDOWN_CUT: &str = "shutdown interrupted admitted work";

#[cfg(aktor_stopping)]
pub const DEPENDENCY_STOPPED: &str = "call stopped because its dependency closed";

#[cfg(feature = "local")]
pub const DISCARDED_CALL: &str = "runner dropped a call without running it";

#[cfg(feature = "local")]
pub const STOPPED_BEFORE_DRAINING: &str = "runner stopped before draining its calls";

#[cfg(any(feature = "local", aktor_dedicated))]
#[derive(Er)]
pub(crate) struct JobCut;

#[cfg(any(aktor_dedicated, feature = "bevy", feature = "local"))]
#[derive(Er)]
pub(crate) enum JobStopped {
    Refused,
    Cancelled,
}
#[cfg(any(aktor_dedicated, feature = "bevy", feature = "local"))]
impl JobStopped {
    pub fn report<E: 'static>(
        self,
        spawned_at: &'static core::panic::Location<'static>,
    ) -> (crate::AktorJobError<E>, String) {
        let failure = er_new!(self).er_at(spawned_at);
        (crate::AktorJobError::Unfinished, failure.er_report())
    }
}

#[cfg(any(aktor_shared_group, feature = "local"))]
pub fn reserve(grace: core::time::Duration) -> core::time::Duration {
    (grace / 10).min(core::time::Duration::from_millis(100))
}

#[cfg(any(aktor_shared_group, feature = "local"))]
pub fn callback_budget(grace: core::time::Duration) -> core::time::Duration {
    grace.saturating_sub(reserve(grace))
}

#[cfg(any(aktor_shared_group, feature = "local"))]
pub fn shutdown_budget(grace: core::time::Duration, owners: u32) -> core::time::Duration {
    let reserve = reserve(grace);
    grace
        .saturating_mul(owners.saturating_add(1))
        .saturating_add(reserve.saturating_mul(owners))
}

#[cfg(any(aktor_shared_group, feature = "local"))]
pub const LOST_REPORT: &str = "Shutdown failed because its final report was unavailable";

#[cfg(any(aktor_shared_group, feature = "local"))]
pub fn application_error(report: crate::AktorShutdownReport, text: String) -> String {
    let mut problems: alloc::vec::Vec<_> = report
        .problems()
        .filter(|problem| !included(&text, problem))
        .collect();

    let heading = problems.first().and_then(|first| first.strip_prefix(&text));
    if !text.is_empty()
        && !heading.is_some_and(|rest| rest.starts_with(" @ ") || rest.starts_with('\n'))
    {
        problems.insert(0, text);
    }
    problems.join("\n")
}

// The app often closes with an error we already have, like a job's that came back out.
#[cfg(any(aktor_shared_group, feature = "local"))]
pub fn failure_reports(failures: &[AktorFailure]) -> impl Iterator<Item = String> {
    let reports: Vec<_> = failures.iter().map(AktorFailure::report).collect();
    let from_app: Vec<_> = failures
        .iter()
        .map(|failure| matches!(failure.source, AktorFailureSource::AppFailed { .. }))
        .collect();

    let mut again = alloc::vec![false; reports.len()];
    for app in (0..reports.len()).filter(|&app| from_app[app]) {
        // "oops" is also the start of "oops\nmore", so take the longest.
        let copy = (0..reports.len())
            .filter(|&index| !from_app[index] && !again[index])
            .filter(|&index| included(&reports[app], &reports[index]))
            .max_by_key(|&index| reports[index].len());
        if let Some(copy) = copy {
            again[copy] = true;
        }
    }

    reports
        .into_iter()
        .zip(again)
        .filter_map(|(report, again)| (!again).then_some(report))
}

#[cfg(any(aktor_shared_group, feature = "local"))]
fn included(report: &str, problem: &str) -> bool {
    let mut lines = problem.lines();
    let Some(first) = lines.next() else {
        return false;
    };

    let mut printed = report.lines();
    while let Some(line) = printed.next() {
        if let Some(indent) = line.strip_suffix(first)
            && indent.bytes().all(|byte| matches!(byte, b' ' | b'|'))
        {
            let mut rest = printed.clone();
            // er doesn't indent an empty line.
            let same = |line: &str| {
                rest.next().is_some_and(|next| {
                    next.strip_prefix(indent) == Some(line)
                        || line.is_empty() && next.trim_matches([' ', '|']).is_empty()
                })
            };

            if lines.clone().all(same) {
                return true;
            }
        }
    }

    false
}

#[cfg(any(aktor_shared_group, feature = "local"))]
#[derive(Er)]
struct NotUpErr {
    msg: &'static str,
}
#[cfg(any(aktor_shared_group, feature = "local"))]
pub fn startup(report: crate::AktorShutdownReport) -> String {
    let problems: alloc::vec::Vec<_> = report.problems().collect();
    if problems.is_empty() {
        return text(er_new!(NotUpErr::new("it was closed during startup")).er_snapshot());
    }

    problems.join("\n")
}

#[cfg(all(aktor_dedicated, any(aktor_shared_group, feature = "local")))]
pub fn summary(shutdown: &crate::AktorShutdownReport) -> ErResult<(), Shutdown> {
    let mut report: ErTree<_> = Shutdown.into();

    for failure in &shutdown.failures {
        report = below(report, failure.delivery.failure());
    }

    for actor in &shutdown.actors {
        if let Some(retirement) = actor
            .retirement()
            .filter(|retirement| *retirement != crate::OwnerExit::Released)
        {
            report = report.er_add(ActorNotReleased {
                actor: actor.name.clone(),
                retirement,
            });
        }

        if actor.ran_past_grace() {
            report = report.er_add(ActorPastGrace {
                actor: actor.name.clone(),
                kind: actor.kind,
            });
        }
    }

    if report.sub.is_empty() {
        return Ok(());
    }

    Err(report)
}

#[cfg(any(aktor_shared_group, feature = "local"))]
#[derive(Er)]
pub struct Shutdown;

#[cfg(any(aktor_shared_group, feature = "local"))]
#[derive(Er)]
struct ActorNotReleased {
    actor: String,
    retirement: crate::OwnerExit,
}

#[cfg(any(aktor_shared_group, feature = "local"))]
#[derive(Er)]
struct ActorPastGrace {
    actor: String,
    kind: crate::AktorExecution,
}
