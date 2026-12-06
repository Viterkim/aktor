use crate::AktorGroupError;
#[cfg(any(aktor_shared_group, feature = "local"))]
use crate::{AktorFailureSource, types::Recorded};
use alloc::string::String;

#[cfg(any(aktor_shared_group, feature = "local"))]
use crate::AktorSetupError;
use er::*;

#[cfg(any(aktor_shared_group, feature = "local"))]
#[cfg_attr(feature = "transport", derive(aktor_macros::AktorData))]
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
pub struct AktorFailureInput {
    pub(crate) source: AktorFailureSource<()>,
    pub(crate) cause: Recorded,
}

#[cfg(any(aktor_shared_group, feature = "local"))]
#[derive(Er)]
pub struct PanicErr(pub ErPanic);

pub fn failure_report(failure: &crate::AktorFailure) -> String {
    let cause = failure.delivery.failure();
    match cause {
        #[cfg(any(aktor_shared_group, feature = "local"))]
        Recorded::Group(_) => failure.report(),
        #[cfg(any(feature = "local", not(aktor_shared_group)))]
        _ => cause.below(failure.source.clone()).er_report(),
    }
}

#[cfg(all(
    any(aktor_shared_group, feature = "local"),
    feature = "std",
    not(target_family = "wasm")
))]
mod late {
    use crate::AktorFailure;
    use er::*;
    use std::{
        io::{self, Write},
        sync::{
            Mutex, TryLockError,
            atomic::{AtomicUsize, Ordering},
            mpsc::{self, Receiver, SyncSender, TrySendError},
        },
        thread,
        time::{Duration, Instant},
    };

    static WRITER: Mutex<Option<SyncSender<AktorFailure>>> = Mutex::new(None);
    static DROPPED: AtomicUsize = AtomicUsize::new(0);
    /// Why the writer couldn't start. The first writer that does prints it with the count.
    static UNSTARTED: Mutex<Vec<io::Error>> = Mutex::new(Vec::new());
    static QUEUED: AtomicUsize = AtomicUsize::new(0);

    pub fn report(failure: &AktorFailure) {
        send(&WRITER, &DROPPED, &UNSTARTED, &QUEUED, failure, || {
            let (sender, queue) = mpsc::sync_channel(64);
            thread::Builder::new()
                .name("aktor late reports".into())
                .spawn(move || print(queue))?;
            Ok(sender)
        });
    }

    /// Waits until the writer printed what was queued so far, at most `bound`. A process that
    /// exits right after its app closed would lose those lines otherwise. With nothing queued
    /// it returns right away, so a normal close never blocks.
    pub fn flush(bound: Duration) {
        let deadline = Instant::now() + bound;
        while QUEUED.load(Ordering::Acquire) != 0 && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(1));
        }
    }

    fn send(
        writer: &Mutex<Option<SyncSender<AktorFailure>>>,
        dropped: &AtomicUsize,
        unstarted: &Mutex<Vec<io::Error>>,
        queued: &AtomicUsize,
        failure: &AktorFailure,
        start: impl FnOnce() -> io::Result<SyncSender<AktorFailure>>,
    ) {
        let mut writer = match writer.try_lock() {
            Ok(guard) => guard,
            Err(TryLockError::Poisoned(err)) => err.into_inner(),
            Err(TryLockError::WouldBlock) => {
                dropped.fetch_add(1, Ordering::Relaxed);
                return;
            }
        };

        if writer.is_none() {
            match start() {
                Ok(sender) => *writer = Some(sender),
                // No writer, so this one is dropped. Why goes out with the count once one starts.
                Err(error) => {
                    lock(unstarted).push(error);
                    dropped.fetch_add(1, Ordering::Relaxed);
                    return;
                }
            }
        }

        if let Some(sender) = writer.as_ref() {
            // Counted before it's sent, the writer may print it before try_send returns.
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
                    let report = super::failure_report(&failure);
                    drop(writeln!(io::stderr(), "{report}"));
                    QUEUED.fetch_sub(1, Ordering::AcqRel);
                }
                Err(mpsc::RecvTimeoutError::Disconnected) => return,
                Err(mpsc::RecvTimeoutError::Timeout) => {}
            }
        }
    }

    #[derive(Er)]
    struct LateWriterErr;
    fn print_dropped(
        dropped: &AtomicUsize,
        unstarted: &Mutex<Vec<io::Error>>,
        mut output: impl Write,
    ) {
        let count = dropped.swap(0, Ordering::Relaxed);
        if count != 0 {
            let reports = if count == 1 { "report" } else { "reports" };
            drop(writeln!(
                output,
                "Aktor dropped {count} late failure {reports}"
            ));
        }

        for error in core::mem::take(&mut *lock(unstarted)) {
            let why = er_new!(LateWriterErr, error).er_report();
            drop(writeln!(output, "{why}"));
        }
    }

    /// Nothing panics while this is held, a poisoned lock still has the errors.
    fn lock(unstarted: &Mutex<Vec<io::Error>>) -> std::sync::MutexGuard<'_, Vec<io::Error>> {
        unstarted
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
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
        print_dropped(&dropped, &unstarted, &mut output);

        let output = String::from_utf8(output).unwrap();
        assert!(output.starts_with("Aktor dropped 2 late failure reports\n"));
        assert!(output.contains("spawn failed"));
    }
}

/// A panic for a local owner that already published its result. There's no report left to hold
/// it, so it goes out the same way a late group failure does, naming the owner when it has one.
#[cfg(all(feature = "local", feature = "std"))]
pub fn report_late_panic(
    owner: Option<&(String, crate::AktorExecution)>,
    phase: crate::AktorPhase,
    payload: &Box<dyn core::any::Any + Send>,
) {
    let panic = crate::panic::panic_tree(payload);
    let text = match owner {
        Some((name, kind)) => {
            let source = AktorFailureSource::Actor {
                id: (),
                name: name.clone(),
                kind: *kind,
                phase,
            };
            er_new!(source, panic).er_report()
        }
        None => er_new!(phase, panic).er_report(),
    };

    #[cfg(not(all(aktor_shared_group, target_family = "wasm")))]
    {
        use std::io::Write;
        drop(writeln!(
            std::io::stderr(),
            "Aktor: a stop callback failed after its actor finished\n{text}"
        ));
    }
    #[cfg(all(aktor_shared_group, target_family = "wasm"))]
    {
        #[wasm_bindgen::prelude::wasm_bindgen]
        extern "C" {
            #[wasm_bindgen(js_namespace = console, js_name = error)]
            fn console_error(message: &str);
        }

        console_error(&alloc::format!(
            "Aktor: a stop callback failed after its actor finished\n{text}"
        ));
    }
}

#[cfg(all(
    any(aktor_shared_group, feature = "local"),
    feature = "std",
    not(target_family = "wasm")
))]
pub use late::flush as flush_late;

/// A late failure printed on the spot, the process is about to be killed.
#[cfg(all(aktor_shared_group, not(target_family = "wasm")))]
pub fn report_before_kill(failure: &crate::AktorFailure) {
    use std::io::Write;

    // The process ends right after this, a failed write has nowhere left to go.
    drop(writeln!(std::io::stderr(), "{}", failure_report(failure)));
}

#[cfg(all(any(aktor_shared_group, feature = "local"), feature = "std"))]
pub fn report_after_callback(failure: &crate::AktorFailure) {
    #[cfg(not(target_family = "wasm"))]
    late::report(failure);

    #[cfg(all(target_family = "wasm", not(aktor_shared_group)))]
    {
        use std::io::Write;
        drop(writeln!(std::io::stderr(), "{}", failure_report(failure)));
    }
    #[cfg(all(aktor_shared_group, target_family = "wasm"))]
    {
        #[wasm_bindgen::prelude::wasm_bindgen]
        extern "C" {
            #[wasm_bindgen(js_namespace = console, js_name = error)]
            fn console_error(message: &str);
        }

        console_error(&failure_report(failure));
    }
}

#[cfg(feature = "transport")]
pub fn codec_error(error: crate::data::DataError) -> ErTree<crate::data::DataError> {
    let (error, report) = error.into_parts();
    error.er_save("codec", (!report.is_empty()).then_some(report))
}

#[cfg(all(any(aktor_shared_group, feature = "local"), target_has_atomic = "ptr"))]
pub(crate) type Stored<E> = ErSharedTree<E>;
// Thumbv6m needs portable atomics to share the error tree across cores.
#[cfg(all(
    any(aktor_shared_group, feature = "local"),
    not(target_has_atomic = "ptr")
))]
pub(crate) type Stored<E> = portable_atomic_util::Arc<ErTree<E>>;

#[cfg(any(
    feature = "local",
    all(
        any(feature = "tokio", feature = "std_thread"),
        not(target_family = "wasm")
    )
))]
pub const SHUTDOWN_CUT: &str = "shutdown interrupted admitted work";

#[cfg(any(
    all(
        any(feature = "tokio", feature = "std_thread"),
        not(target_family = "wasm")
    ),
    feature = "bevy",
    feature = "local",
    all(
        feature = "wasm_browser_workers",
        target_family = "wasm",
        target_os = "unknown"
    )
))]
pub const DEPENDENCY_STOPPED: &str = "call stopped because its dependency closed";

#[cfg(feature = "local")]
pub const DISCARDED_CALL: &str = "runner dropped a call without running it";

#[cfg(feature = "local")]
pub const STOPPED_BEFORE_DRAINING: &str = "runner stopped before draining its calls";

#[cfg(any(
    feature = "local",
    all(
        any(feature = "tokio", feature = "std_thread"),
        not(target_family = "wasm")
    )
))]
#[derive(Er)]
pub(crate) struct JobCut {
    pub spawned_at: &'static core::panic::Location<'static>,
}

/// A `FinishBeforeEnd` job handed in after its actor started closing, it never ran.
#[cfg(any(aktor_dedicated, feature = "bevy", feature = "local"))]
#[derive(Er)]
pub(crate) struct JobRefused {
    pub spawned_at: &'static core::panic::Location<'static>,
}

impl From<AktorGroupError> for (AktorGroupError, String) {
    #[track_caller]
    fn from(error: AktorGroupError) -> Self {
        let tree = match &error {
            AktorGroupError::StartFailed { report } => {
                let shutdown = summary(report, None);
                er_new!(error).er_add(shutdown)
            }
            _ => er_new!(error),
        };
        let report = tree.er_report();
        (tree.top, report)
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

pub fn summary(
    shutdown: &crate::AktorShutdownReport,
    skip: Option<crate::FailureId>,
) -> Option<ErTree<Shutdown>> {
    let mut report: ErTree<_> = Shutdown.into();

    for failure in &shutdown.failures {
        if Some(failure.id) == skip {
            continue;
        }

        report = match failure.delivery.failure() {
            #[cfg(all(target_has_atomic = "ptr", any(aktor_shared_group, feature = "local")))]
            Recorded::Group(tree) => report.er_add(tree.clone()),
            #[cfg(any(
                feature = "local",
                not(aktor_shared_group),
                not(target_has_atomic = "ptr")
            ))]
            cause => report.er_add(cause.below(failure.source.clone())),
        };
    }

    #[cfg(any(aktor_shared_group, feature = "local"))]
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

    (!report.sub.is_empty()).then_some(report)
}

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

impl<E: 'static> From<crate::AktorJobError<E>> for (crate::AktorJobError<E>, String) {
    #[track_caller]
    fn from(error: crate::AktorJobError<E>) -> Self {
        let tree = er_new!(error);
        let report = tree.er_report();
        (tree.top, report)
    }
}
