#[cfg(aktor_dedicated)]
use crate::below;
use crate::quit::AktorStop;
use crate::{
    AktorFailureSource, AktorHow, AktorPlace, AktorSetupError, RecordedFailure, Uncounted,
};
use alloc::{string::String, vec::Vec};
use er::*;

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

pub struct AktorFailureInput {
    pub(crate) tree: ErTree<AktorFailureSource<()>>,
    pub uncounted: Option<Uncounted>,
    pub known: Option<alloc::boxed::Box<Verdict>>,
}
shows! {
    [] AktorFailureInput;
}

#[cfg(feature = "std")]
#[cfg_attr(feature = "transport", derive(pakke::Pak))]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Panicked {
    pub text: String,
    pub at: Option<AktorPlace>,
}

#[cfg(all(feature = "local", not(feature = "std")))]
pub type Panicked = core::convert::Infallible;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Verdict {
    pub how: AktorHow,
    pub panicked: bool,
    pub at: Option<AktorPlace>,
}

#[cfg(any(aktor_threads, feature = "bevy", feature = "local"))]
pub use pushes::{PushWatch, Stuck, piled_up};

#[cfg(any(aktor_threads, feature = "bevy", feature = "local"))]
mod pushes {
    use crate::AktorOperation;
    use core::time::Duration;
    use er::*;
    #[cfg(any(aktor_threads, feature = "bevy", aktor_cross_core))]
    use portable_atomic::{AtomicBool, Ordering};

    #[derive(Clone, Copy, Er)]
    pub struct Stuck {
        waiting: usize,
        running: Option<AktorOperation>,
        no_progress_for_at_least: Duration,
    }

    pub fn piled_up(waiting: usize, capacity: usize) -> bool {
        waiting > capacity.max(64)
    }

    #[cfg(aktor_instant)]
    type Timer = crate::AktorInstant;
    #[cfg(not(aktor_instant))]
    type Timer = alloc::boxed::Box<dyn Fn() -> bool>;

    #[derive(Default)]
    pub struct PushWatch {
        pub running: Option<AktorOperation>,
        timer: Option<Timer>,
        done: u32,
    }
    impl PushWatch {
        pub fn finished(&mut self) {
            self.timer = None;
            self.running = None;
            self.done = self.done.wrapping_add(1);
        }

        #[cfg(any(aktor_threads, feature = "bevy", aktor_cross_core))]
        pub fn refresh(&mut self, completed: &AtomicBool) {
            if completed.load(Ordering::Acquire) {
                self.finished();
                completed.store(false, Ordering::Relaxed);
            }
        }

        #[cfg(any(aktor_threads, feature = "bevy", aktor_cross_core))]
        pub fn done(&mut self, completed: &AtomicBool) -> u32 {
            self.refresh(completed);
            self.done
        }

        pub fn pushed(
            &mut self,
            waiting: usize,
            grace: Duration,
            #[cfg(aktor_instant)] now: &crate::AktorInstant,
            #[cfg(not(aktor_instant))] signal: &crate::local::StopSignal,
        ) -> Option<Stuck> {
            #[cfg(aktor_instant)]
            let elapsed = {
                let since = self.timer.get_or_insert(*now);
                let elapsed = now.saturating_duration_since(*since);
                #[cfg(not(any(aktor_browser, aktor_native_slots)))]
                let elapsed = Duration::from(elapsed);
                if elapsed <= grace {
                    return None;
                }
                elapsed
            };
            #[cfg(not(aktor_instant))]
            let elapsed = {
                let expired = self.timer.get_or_insert_with(|| signal.past_grace(grace));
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

#[cfg(aktor_shared_group)]
pub use calls::LateCalls;
#[cfg(aktor_worker_server)]
pub use calls::print;

pub fn call_on_failure(
    on_failure: impl FnOnce((crate::AktorFailure, String)),
    failure: (crate::AktorFailure, String),
) {
    #[cfg(feature = "std")]
    {
        let report = failure.1.clone();
        if let Err(panics) = crate::panic::caught(|| on_failure(failure)) {
            let message = alloc::format!(
                "{}\nOriginal report passed to `on_failure`:\n{report}",
                crate::panic::lines(&panics)
            );
            print_late("Aktor: your `on_failure` panicked", &message);
        }
    }
    #[cfg(not(feature = "std"))]
    on_failure(failure);
}

#[cfg(feature = "local")]
pub fn late_call(
    on_failure: fn((crate::AktorFailure, String)),
    name: &str,
    operation: crate::AktorOperation,
) {
    let report = alloc::format!(
        "{} called at {} cannot receive a reply because {name} is closed",
        operation.name,
        operation.caller
    );
    let what = crate::AktorWhat::CallAfterClose;
    let failure = crate::AktorFailure::new(
        name.into(),
        what,
        Some(operation.caller),
        AktorHow::NeverRan.into(),
    );

    call_on_failure(on_failure, (failure, report));
}

#[cfg(aktor_shared_group)]
mod calls {
    #[cfg(aktor_browser)]
    use crate::group::Instant;
    use crate::group::failures::FailureReport;
    use crate::{
        AktorOperation,
        lock::{Mutex, lock},
    };
    use core::panic::Location;
    use std::collections::BTreeSet;
    #[cfg(not(aktor_browser))]
    use std::time::Instant;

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

        pub fn first(&self, name: &str, operation: AktorOperation) -> Option<FailureReport> {
            let closed = lock(&self.0).closed?;
            self.first_since(closed, name, operation)
        }

        pub fn first_since(
            &self,
            closed: Instant,
            name: &str,
            operation: AktorOperation,
        ) -> Option<FailureReport> {
            let caller = operation.caller;
            if !lock(&self.0).warned.insert(caller) {
                return None;
            }

            let seconds = Instant::now().saturating_duration_since(closed).as_secs();
            let function = operation
                .name
                .rsplit_once("::")
                .map_or(operation.name, |(_, name)| name);
            let report = format!(
                "{function} was called {seconds} s after {name} closed. No reply is possible ({}:{})",
                caller.file(),
                caller.line()
            );
            let what = crate::AktorWhat::CallAfterClose;
            let never_ran = crate::AktorHow::NeverRan.into();
            let failure = crate::AktorFailure::new(name.into(), what, Some(caller), never_ran);

            Some((failure, report))
        }
    }

    #[cfg(aktor_worker_server)]
    pub fn print(message: &str) {
        #[cfg(not(aktor_browser))]
        {
            use std::io::Write;
            drop(writeln!(std::io::stderr(), "{message}"));
        }
        #[cfg(aktor_browser)]
        console_warn(message);
    }

    #[cfg(aktor_browser)]
    #[wasm_bindgen::prelude::wasm_bindgen]
    extern "C" {
        #[wasm_bindgen(js_namespace = console, js_name = warn)]
        fn console_warn(message: &str);
    }
}

#[cfg(aktor_shared_group)]
pub const JOBS_DROP: core::time::Duration = core::time::Duration::from_millis(20);

#[cfg(aktor_shared_group)]
pub const FINAL_GRACE: core::time::Duration = core::time::Duration::from_millis(100);

#[cfg(aktor_dedicated)]
mod late {
    use super::FINAL_GRACE;
    use crate::lock::Mutex;
    use er::*;
    use parking_lot::Condvar;
    use std::{
        collections::VecDeque,
        io::{self, Write},
        sync::{
            atomic::{AtomicUsize, Ordering},
            mpsc,
        },
        time::{Duration, Instant},
    };

    const MAX_QUEUED: usize = 64;
    pub const PRINT_TIMEOUT: Duration = Duration::from_secs(1);

    static LATE: Mutex<Late> = Mutex::new(Late::new());
    static QUEUED: Condvar = Condvar::new();
    static UNPRINTED: AtomicUsize = AtomicUsize::new(0);

    // Count reports before they're queued or the process can exit while we're formatting one.
    pub struct Unprinted(());
    impl Unprinted {
        pub fn new() -> Self {
            UNPRINTED.fetch_add(1, Ordering::AcqRel);
            Self(())
        }
    }
    impl Drop for Unprinted {
        fn drop(&mut self) {
            UNPRINTED.fetch_sub(1, Ordering::AcqRel);
        }
    }

    pub struct LateFailure {
        render: Box<dyn FnOnce() -> String + Send>,
        unprinted: Unprinted,
    }
    impl LateFailure {
        pub fn text(render: impl FnOnce() -> String + Send + 'static) -> Self {
            Self {
                render: Box::new(render),
                unprinted: Unprinted::new(),
            }
        }

        pub fn queue(self) -> bool {
            let writing = LATE.lock().add(self, || {
                crate::impls::spawn_thread("aktor late reports", Box::new(write))
            });

            if writing {
                QUEUED.notify_one();
            }
            writing
        }

        pub fn print(self) {
            LATE.lock().queue.push_back(self);
            print_queued();
        }
    }

    #[derive(Er)]
    struct LateWriterErr;

    struct Late {
        writing: bool,
        queue: VecDeque<LateFailure>,
        dropped: usize,
        unstarted: Option<ErTree<LateWriterErr>>,
    }
    impl Late {
        const fn new() -> Self {
            Self {
                writing: false,
                queue: VecDeque::new(),
                dropped: 0,
                unstarted: None,
            }
        }

        fn add(&mut self, failure: LateFailure, start: impl FnOnce() -> io::Result<()>) -> bool {
            if self.queue.len() < MAX_QUEUED {
                self.queue.push_back(failure);
            } else {
                self.dropped += 1;
            }

            if !self.writing {
                match start() {
                    Ok(()) => self.writing = true,
                    Err(error) => self.unstarted = Some(er_new!(LateWriterErr, error)),
                }
            }
            self.writing
        }

        fn take(&mut self) -> Self {
            Self {
                writing: self.writing,
                queue: core::mem::take(&mut self.queue),
                dropped: core::mem::take(&mut self.dropped),
                unstarted: self.unstarted.take(),
            }
        }

        fn print(self, mut output: impl Write) {
            if self.queue.is_empty() && self.dropped == 0 && self.unstarted.is_none() {
                return;
            }

            let mut lines = Vec::new();

            if let Some(error) = &self.unstarted {
                lines.push(super::text(error.er_snapshot()));
            }
            if self.dropped != 0 {
                lines.push(format!(
                    "Aktor dropped {}",
                    count(self.dropped, "late failure report")
                ));
            }
            let (reports, unprinted): (Vec<_>, Vec<_>) = self
                .queue
                .into_iter()
                .map(|failure| ((failure.render)(), failure.unprinted))
                .unzip();
            lines.extend(reports);

            // Write in one piece because `print_before_exit` can print without locking stderr.
            lines.push(String::new());
            drop(output.write_all(lines.join("\n").as_bytes()));
            drop(unprinted);
        }
    }

    fn count(number: usize, what: &str) -> String {
        let plural = if number == 1 { "" } else { "s" };
        format!("{number} {what}{plural}")
    }

    // Lock stderr first. If it blocks, `print_before_exit` needs the queue intact.
    fn print_queued() {
        let stderr = io::stderr().lock();
        let late = LATE.lock().take();
        late.print(stderr);
    }

    fn write() {
        loop {
            {
                let mut late = LATE.lock();
                while late.queue.is_empty() {
                    QUEUED.wait(&mut late);
                }
            }

            print_queued();
        }
    }

    pub fn waiting() -> bool {
        UNPRINTED.load(Ordering::Acquire) != 0
    }

    pub async fn flush(deadline: Instant) {
        while waiting() && Instant::now() < deadline {
            crate::group::shutdown::timer(Duration::from_millis(1)).await;
        }
    }

    // A full pipe can block exit, so let another thread print.
    pub fn print_before_exit() -> bool {
        if !waiting() {
            return true;
        }

        let deadline = Instant::now() + FINAL_GRACE;
        let (done, printed) = mpsc::channel();
        let worker = crate::impls::spawn_thread(
            "aktor last words",
            Box::new(move || {
                let _ = done.send(drain_reports(deadline, unlocked_stderr()));
            }),
        );

        match worker {
            Ok(()) => printed.recv_timeout(PRINT_TIMEOUT).unwrap_or(false),
            Err(_) => drain_reports(deadline, unlocked_stderr()),
        }
    }

    fn drain_reports(deadline: Instant, mut output: impl Write) -> bool {
        loop {
            let late = LATE.lock().take();
            late.print(&mut output);

            let remaining = UNPRINTED.load(Ordering::Acquire);
            if remaining == 0 {
                return true;
            }
            if Instant::now() >= deadline {
                let missing = count(remaining, "late failure");
                drop(output.write_all(
                    format!("Aktor couldn't print {missing} before the process ended\n").as_bytes(),
                ));
                return false;
            }

            std::thread::sleep(Duration::from_millis(1));
        }
    }

    fn unlocked_stderr() -> Box<dyn Write> {
        #[cfg(unix)]
        let handle = std::os::fd::AsFd::as_fd(&io::stderr()).try_clone_to_owned();
        #[cfg(windows)]
        let handle = std::os::windows::io::AsHandle::as_handle(&io::stderr()).try_clone_to_owned();

        #[cfg(any(unix, windows))]
        if let Ok(handle) = handle {
            return Box::new(std::fs::File::from(handle));
        }
        Box::new(io::stderr())
    }

    #[cfg(test)]
    #[test]
    fn report_recovers() {
        let mut late = Late::new();

        let writing = late.add(LateFailure::text(|| "late test failure".into()), || {
            Err(io::Error::other("spawn failed"))
        });
        assert!(!writing);
        late.add(LateFailure::text(|| "late test failure".into()), || Ok(()));
        late.add(LateFailure::text(|| "late test failure".into()), || {
            panic!("already running")
        });

        let mut output = Vec::new();
        late.print(&mut output);
        let text = String::from_utf8(output).unwrap();
        assert_eq!(text.matches("late test failure").count(), 3, "{text}");
        assert!(text.contains("spawn failed"), "{text}");
    }
}

#[cfg(all(any(aktor_cross_core, feature = "local"), feature = "std"))]
pub fn report_late_panic(
    owner: Option<&(String, crate::AktorExecution)>,
    phase: crate::AktorPhase,
    payload: &Box<dyn core::any::Any + Send>,
) {
    let panic = crate::panic::panics_in(payload);
    let verdict = Verdict::panicked(&panic);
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

    let name = owner.map(|(name, _)| name.clone()).unwrap_or_default();
    report_to_open_app(name, crate::AktorWhat::Actor, None, (verdict, report));
}

#[cfg(feature = "std")]
pub fn report_to_open_app(
    name: String,
    what: crate::AktorWhat,
    line: Option<&'static core::panic::Location<'static>>,
    (verdict, report): (Verdict, String),
) {
    #[cfg(aktor_shared_group)]
    {
        let failure = crate::AktorFailure::new(name, what, line, verdict);
        crate::group::failures::report_to_open_app((failure, report), None);
    }
    #[cfg(not(aktor_shared_group))]
    {
        let _ = (what, line, verdict);
        print_late(
            &format!("Aktor: no app is available to report the failure of {name}"),
            &report,
        );
    }
}

#[cfg(feature = "std")]
pub fn print_late(heading: &str, report: &str) {
    print_error(alloc::format!("{heading}\n{report}"));
}

#[cfg(feature = "std")]
pub fn report_after_callback(failure: &crate::RecordedFailure) {
    print_error(failure.report());
}

#[cfg(feature = "std")]
fn print_error(text: String) {
    #[cfg(aktor_dedicated)]
    LateFailure::text(move || text).print();

    #[cfg(all(aktor_shared_group, not(aktor_dedicated)))]
    {
        #[wasm_bindgen::prelude::wasm_bindgen]
        extern "C" {
            #[wasm_bindgen(js_namespace = console, js_name = error)]
            fn console_error(message: &str);
        }

        console_error(&text);
    }

    #[cfg(not(aktor_shared_group))]
    {
        use std::io::Write;
        drop(writeln!(std::io::stderr(), "{text}"));
    }
}

#[cfg(aktor_dedicated)]
pub use late::{
    LateFailure, PRINT_TIMEOUT, Unprinted, flush as flush_late, print_before_exit,
    waiting as late_waiting,
};

pub fn in_aktor(file: &str) -> bool {
    let src = file!().len() - "report.rs".len();

    file.starts_with(&file!()[..src])
}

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

#[cfg(target_has_atomic = "ptr")]
pub(crate) type Stored<E> = ErSharedTree<E>;
#[cfg(not(target_has_atomic = "ptr"))]
pub(crate) type Stored<E> = portable_atomic_util::Arc<ErTree<E>>;

#[cfg(any(aktor_threads, feature = "bevy", feature = "local"))]
#[derive(Er)]
pub struct RuntimeDroppedActor;

#[cfg(any(feature = "local", aktor_dedicated))]
pub const SHUTDOWN_CUT: ShutdownCut = ShutdownCut;
#[cfg(any(feature = "local", aktor_dedicated))]
#[derive(Debug)]
pub struct ShutdownCut;
#[cfg(any(feature = "local", aktor_dedicated))]
impl core::fmt::Display for ShutdownCut {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.write_str("the shutdown deadline expired before the operation finished")
    }
}
#[cfg(any(feature = "local", aktor_dedicated))]
impl core::error::Error for ShutdownCut {}

#[cfg(any(aktor_stopping, feature = "local"))]
pub const DEPENDENCY_STOPPED: DependencyStopped = DependencyStopped;
#[cfg(any(aktor_stopping, feature = "local"))]
#[derive(Debug)]
pub struct DependencyStopped;
#[cfg(any(aktor_stopping, feature = "local"))]
impl core::fmt::Display for DependencyStopped {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.write_str("call stopped because its dependency closed")
    }
}
#[cfg(any(aktor_stopping, feature = "local"))]
impl core::error::Error for DependencyStopped {}

#[cfg(feature = "local")]
pub const STOPPED_BEFORE_DRAINING: &str = "runner stopped before draining its calls";

#[cfg(any(feature = "local", aktor_dedicated))]
#[derive(Er)]
#[er(fmt = "the job did not finish before the shutdown deadline")]
pub(crate) struct JobCut;

#[cfg(aktor_works)]
#[derive(Er)]
#[er(no_new, fmt = "{msg}")]
pub struct NotDone {
    msg: &'static str,
    #[er(fmt_skip)]
    pub at_stop: crate::AktorAtStop,
    #[er(fmt_skip)]
    pub dropped: bool,
    #[er(source)]
    stop: Option<AktorStop>,
}
#[cfg(aktor_works)]
impl NotDone {
    pub fn of(work: &crate::work::Work) -> Self {
        Self {
            stop: work.cant_wait().then_some(AktorStop),
            msg: match work.at_stop {
                _ if work.cant_wait() => "shutdown continues without waiting for the running body",
                _ if work.is_settled() => {
                    "`end` finished. The thread or work it spawned was still running at the shutdown deadline"
                }
                crate::AktorAtStop::CanBeCut
                | crate::AktorAtStop::MustStart
                | crate::AktorAtStop::CantStop => "still running at the shutdown deadline",
                crate::AktorAtStop::MustFinish => {
                    "`MustFinish` work exceeded the shutdown deadline. Some changes may be unsaved"
                }
            },
            at_stop: work.at_stop,
            dropped: false,
        }
    }

    pub fn dropped(work: &crate::work::Work) -> Self {
        Self {
            dropped: true,
            ..Self::of(work)
        }
    }
}

#[derive(Er)]
#[er(no_new)]
pub struct LastInputLost {
    msg: &'static str,
}
impl LastInputLost {
    pub fn stopped() -> Self {
        Self {
            msg: "the actor stopped before processing the latest input",
        }
    }
}

#[cfg(any(aktor_threads, feature = "bevy", feature = "local"))]
#[derive(Er)]
#[er(no_new)]
pub struct PushesNeverRan {
    waiting: usize,
    calls: Vec<&'static str>,
}
#[cfg(any(aktor_threads, feature = "bevy", feature = "local"))]
impl PushesNeverRan {
    pub fn of(pushed: impl Iterator<Item = crate::AktorOperation>) -> Option<Self> {
        let mut calls: Vec<_> = pushed.map(|operation| operation.name).collect();
        let waiting = calls.len();
        calls.sort_unstable();
        calls.dedup();

        (waiting > 0).then_some(Self { waiting, calls })
    }

    #[cfg(any(aktor_threads, feature = "bevy", aktor_browser_workers))]
    pub fn failure(self, source: AktorFailureSource<()>) -> AktorFailureInput {
        AktorFailureInput {
            tree: er_new!(source, self),
            uncounted: Some(Uncounted::BehindAnother),
            known: None,
        }
    }
}

#[cfg(any(aktor_threads, feature = "bevy", feature = "local"))]
#[derive(Er)]
pub struct EndTimeout {
    pub grace: core::time::Duration,
}

#[cfg(any(aktor_threads, feature = "bevy", feature = "local"))]
#[derive(Clone, Copy, Er)]
pub(crate) enum JobGone {
    #[er(fmt = "the actor closed before the job started")]
    Refused,
    #[er(fmt = "the actor closed before the job finished")]
    Lost,
    #[cfg(any(aktor_threads, feature = "bevy"))]
    #[er(fmt = "the actor was stuck at the shutdown deadline. The job had not finished")]
    StillRunning,
}

#[cfg(any(aktor_threads, feature = "bevy", feature = "local"))]
#[derive(Clone, Copy)]
pub(crate) enum JobBroke {
    NeverRan,
    Crashed,
    #[cfg(any(aktor_threads, feature = "bevy"))]
    StillRunning,
}
#[cfg(any(aktor_threads, feature = "bevy", feature = "local"))]
impl JobBroke {
    pub fn dropped(at_stop: crate::AktorAtStop, started: bool) -> Option<(Self, JobGone)> {
        use crate::AktorAtStop::*;

        match (at_stop, started) {
            (CanBeCut | CantStop, _) | (MustStart, true) => None,
            (MustStart | MustFinish, false) => Some((Self::NeverRan, JobGone::Refused)),
            (MustFinish, true) => Some((Self::Crashed, JobGone::Lost)),
        }
    }

    pub fn error<E>(self) -> crate::AktorWentError<E> {
        use crate::AktorWentError;

        match self {
            Self::NeverRan => AktorWentError::NeverRan,
            Self::Crashed => AktorWentError::Crashed,
            #[cfg(any(aktor_threads, feature = "bevy"))]
            Self::StillRunning => AktorWentError::StillRunning,
        }
    }
}

#[cfg(any(aktor_threads, feature = "bevy", feature = "local"))]
pub(crate) enum Told {
    Recorded(crate::Delivery),
    Unread {
        failure: crate::AktorFailure,
        report: String,
    },
}
#[cfg(any(aktor_threads, feature = "bevy", feature = "local"))]
impl Told {
    pub fn unread(
        name: String,
        caller: &'static core::panic::Location<'static>,
        failure: AktorFailureInput,
    ) -> Self {
        let what = crate::AktorWhat::Job;

        Self::Unread {
            failure: crate::AktorFailure::new(name, what, Some(caller), failure.verdict()),
            report: text(failure.tree.er_snapshot()),
        }
    }

    pub fn into_report(self) -> String {
        match self {
            Self::Recorded(delivery) => delivery.report(),
            Self::Unread { report, .. } => report,
        }
    }
}

pub fn callback_time(grace: core::time::Duration) -> core::time::Duration {
    if grace.is_zero() {
        core::time::Duration::from_secs(1)
    } else {
        grace
    }
}

#[cfg(any(aktor_shared_group, feature = "local"))]
#[derive(Er)]
#[er(fmt = "`MustFinish` work returned a stop error instead of finishing")]
pub struct DidntFinish;
#[cfg(any(aktor_shared_group, feature = "local"))]
impl DidntFinish {
    pub fn of(at_stop: crate::AktorAtStop, only_stops: bool) -> impl Iterator<Item = Self> {
        (only_stops && at_stop == crate::AktorAtStop::MustFinish)
            .then_some(Self)
            .into_iter()
    }
}

impl Uncounted {
    pub fn passed_on(
        at_stop: crate::AktorAtStop,
        only_stops: bool,
        asked: impl FnOnce() -> bool,
    ) -> Option<Self> {
        use crate::AktorAtStop::*;

        match at_stop {
            MustFinish => None,
            CanBeCut | MustStart | CantStop => (only_stops && asked()).then_some(Self::PassedOn),
        }
    }

    pub const ALL: &[Self] = &[
        #[cfg(any(aktor_threads, feature = "bevy", feature = "local"))]
        Self::BehindAnother,
        Self::WhileClosing,
        Self::PassedOn,
        #[cfg(aktor_dedicated)]
        Self::Note,
    ];

    pub fn heading(self) -> &'static str {
        match self {
            Self::WhileClosing => "Reported during shutdown and excluded from the failure count:",
            Self::PassedOn => {
                "Stop errors propagated during shutdown, excluded from the failure count:"
            }
            #[cfg(any(aktor_threads, feature = "bevy", feature = "local"))]
            Self::BehindAnother => "Consequences of the failure above, counted with that failure:",
            #[cfg(aktor_dedicated)]
            Self::Note => "Not counted as a failure:",
        }
    }
}

#[cfg(any(aktor_works, aktor_threads, feature = "bevy"))]
pub const NOBODY_STOPPED: &str = "work ended without a stop request";

pub const LOST_REPORT: &str = "Shutdown failed because its final report was unavailable";

pub fn application_error(report: crate::CloseRecord, text: String) -> String {
    let mut problems = report.problems();
    problems.retain(|problem| !included(&text, problem));

    let in_heading = problems
        .first()
        .and_then(|first| first.strip_prefix(&text))
        .is_some_and(|rest| rest.starts_with(" @ ") || rest.starts_with('\n'));
    if !text.is_empty() && !in_heading {
        problems.insert(0, text);
    }
    problems.join("\n")
}

pub fn failure_reports(failures: &[&RecordedFailure]) -> Vec<(Option<Uncounted>, String)> {
    let reports: Vec<_> = failures.iter().map(|failure| failure.report()).collect();
    let from_app: Vec<_> = failures
        .iter()
        .map(|failure| matches!(failure.source, AktorFailureSource::AppFailed { .. }))
        .collect();

    let mut duplicate = alloc::vec![false; reports.len()];
    for app in (0..reports.len()).filter(|&app| from_app[app]) {
        let copy = (0..reports.len())
            .filter(|&index| !from_app[index] && !duplicate[index])
            .filter(|&index| included(&reports[app], &reports[index]))
            .max_by_key(|&index| reports[index].len());
        if let Some(copy) = copy {
            duplicate[copy] = true;
        }
    }

    reports
        .into_iter()
        .zip(duplicate)
        .zip(failures)
        .filter_map(|((report, duplicate), failure)| {
            (!duplicate).then_some((failure.uncounted, report))
        })
        .collect()
}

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

#[derive(Er)]
#[er(fmt = "shutdown began during startup")]
struct NotUpErr {
    #[er(source)]
    stop: AktorStop,
}
pub fn startup(report: crate::CloseRecord) -> String {
    let problems = report.problems();
    if problems.is_empty() {
        return text(er_new!(NotUpErr::new(AktorStop)).er_snapshot());
    }

    problems.join("\n")
}

#[cfg(aktor_dedicated)]
pub fn summary(shutdown: &crate::CloseRecord) -> ErResult<(), Shutdown> {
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

#[cfg(aktor_dedicated)]
#[derive(Er)]
pub struct Shutdown;

#[cfg(aktor_dedicated)]
#[derive(Er)]
struct ActorNotReleased {
    actor: String,
    retirement: crate::OwnerExit,
}

#[cfg(aktor_dedicated)]
#[derive(Er)]
struct ActorPastGrace {
    actor: String,
    kind: crate::AktorExecution,
}
