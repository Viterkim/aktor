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

pub fn user_report(mut snapshot: ErSnapshot) -> String {
    hide_driver_locations(&mut snapshot);
    snapshot.er_report()
}

pub fn failure_report(failure: &crate::AktorFailure) -> String {
    let cause = failure.delivery.failure();
    match cause {
        #[cfg(any(aktor_shared_group, feature = "local"))]
        Recorded::Group(_) => failure.report(),
        _ => user_report(cause.below(failure.source.clone()).er_snapshot()),
    }
}

#[cfg(all(
    any(aktor_shared_group, feature = "local"),
    feature = "std",
    not(target_family = "wasm")
))]
mod late {
    use crate::AktorFailure;
    use std::{
        io::{self, Write},
        sync::{
            Mutex, TryLockError,
            atomic::{AtomicUsize, Ordering},
            mpsc::{self, Receiver, SyncSender, TrySendError},
        },
        thread,
        time::Duration,
    };

    static WRITER: Mutex<Option<SyncSender<AktorFailure>>> = Mutex::new(None);
    static DROPPED: AtomicUsize = AtomicUsize::new(0);

    pub fn report(failure: &AktorFailure) {
        send(&WRITER, &DROPPED, failure, || {
            let (sender, queue) = mpsc::sync_channel(64);
            thread::Builder::new()
                .name("aktor late reports".into())
                .spawn(move || print(queue))?;
            Ok(sender)
        });
    }

    fn send(
        writer: &Mutex<Option<SyncSender<AktorFailure>>>,
        dropped: &AtomicUsize,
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
            *writer = start().ok();
        }

        if let Some(sender) = writer.as_ref() {
            match sender.try_send(failure.clone()) {
                Ok(()) => return,
                Err(TrySendError::Full(_)) => {}
                Err(TrySendError::Disconnected(_)) => *writer = None,
            }
        }
        dropped.fetch_add(1, Ordering::Relaxed);
    }

    fn print(queue: Receiver<AktorFailure>) {
        loop {
            print_dropped(&DROPPED, io::stderr());
            match queue.recv_timeout(Duration::from_secs(60)) {
                Ok(failure) => {
                    let report = super::failure_report(&failure);
                    drop(writeln!(io::stderr(), "{report}"));
                }
                Err(mpsc::RecvTimeoutError::Disconnected) => return,
                Err(mpsc::RecvTimeoutError::Timeout) => {}
            }
        }
    }

    fn print_dropped(dropped: &AtomicUsize, mut output: impl Write) {
        let count = dropped.swap(0, Ordering::Relaxed);
        if count != 0 {
            let reports = if count == 1 { "report" } else { "reports" };
            drop(writeln!(
                output,
                "Aktor dropped {count} late failure {reports}"
            ));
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
            er::er_new!(crate::AktorFailureSource::ShutdownCallback).into(),
        );
        let writer = Mutex::new(None);
        let dropped = AtomicUsize::new(0);
        let (sender, queue) = mpsc::sync_channel(1);

        send(&writer, &dropped, &failure, || {
            Err(io::Error::other("spawn failed"))
        });
        send(&writer, &dropped, &failure, || Ok(sender));
        send(&writer, &dropped, &failure, || panic!("already running"));
        queue.try_recv().unwrap();

        let mut output = Vec::new();
        print_dropped(&dropped, &mut output);
        print_dropped(&dropped, &mut output);
        assert_eq!(output, b"Aktor dropped 2 late failure reports\n");
    }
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

fn hide_driver_locations(snapshot: &mut ErSnapshot) {
    for row in &mut snapshot.rows {
        match row {
            ErSnapshotRow::Error(entry) => {
                if let Some(location) = &entry.src_location
                    && driver_file(&location.file)
                {
                    entry.src_location = None;
                }
            }
            ErSnapshotRow::Saved { saved, .. } => {
                if let ErSavedKind::Snapshot(nested) = &mut saved.kind {
                    hide_driver_locations(nested);
                }
            }
        }
    }
}

fn driver_file(file: &str) -> bool {
    file.starts_with(concat!(env!("CARGO_MANIFEST_DIR"), "/src/"))
        || file.starts_with("aktor/src/")
        || file!()
            .strip_suffix("report.rs")
            .is_some_and(|src| src != "src/" && file.starts_with(src))
}

#[cfg(feature = "transport")]
pub fn codec_error(error: crate::data::DataError) -> ErTree<crate::data::DataError> {
    let (error, report) = error.into_parts();
    error.er_save("codec", (!report.is_empty()).then_some(report))
}

#[cfg(target_has_atomic = "ptr")]
pub(crate) type Stored<E> = ErSharedTree<E>;
// Thumbv6m needs portable atomics to share the error tree across cores.
#[cfg(not(target_has_atomic = "ptr"))]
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
    all(
        feature = "wasm_browser_workers",
        target_family = "wasm",
        target_os = "unknown"
    )
))]
pub const DEPENDENCY_STOPPED: &str = "call stopped because its dependency closed";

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
        let report = user_report(tree.er_snapshot());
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

#[cfg(any(
    feature = "local",
    feature = "tokio",
    feature = "std_thread",
    feature = "wasm_browser_workers"
))]
pub fn shutdown_budget(grace: core::time::Duration, owners: u32) -> core::time::Duration {
    let reserve = reserve(grace);
    grace
        .saturating_mul(owners.saturating_add(1))
        .saturating_add(reserve.saturating_mul(owners))
}

#[cfg(any(
    feature = "local",
    feature = "tokio",
    all(feature = "std_thread", not(target_family = "wasm"))
))]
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

        let cause = failure.delivery.failure();
        #[cfg(all(target_has_atomic = "ptr", any(aktor_shared_group, feature = "local")))]
        if let crate::types::Recorded::Group(tree) = cause {
            report = report.er_add(tree.clone());
            continue;
        }
        report = report.er_add(cause.below(failure.source.clone()));
    }

    #[cfg(any(
        feature = "local",
        feature = "tokio",
        all(feature = "std_thread", not(target_family = "wasm"))
    ))]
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

#[cfg(any(
    feature = "local",
    feature = "tokio",
    all(feature = "std_thread", not(target_family = "wasm"))
))]
#[derive(Er)]
struct ActorNotReleased {
    actor: String,
    retirement: crate::OwnerExit,
}

#[cfg(any(
    feature = "local",
    feature = "tokio",
    all(feature = "std_thread", not(target_family = "wasm"))
))]
#[derive(Er)]
struct ActorPastGrace {
    actor: String,
    kind: crate::AktorExecution,
}

impl<E: 'static> From<crate::AktorJobError<E>> for (crate::AktorJobError<E>, String) {
    #[track_caller]
    fn from(error: crate::AktorJobError<E>) -> Self {
        let tree = er_new!(error);
        let report = user_report(tree.er_snapshot());
        (tree.top, report)
    }
}
