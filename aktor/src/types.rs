#[cfg(any(aktor_shared_group, feature = "local"))]
pub(crate) mod group;
pub mod output;
#[cfg(feature = "transport")]
pub(crate) mod worker_start;
#[cfg(any(aktor_threads, feature = "bevy", feature = "local"))]
pub(crate) use output::AktorCleanupFailure;
pub use output::AktorOutput;
#[cfg(any(aktor_shared_group, feature = "local"))]
pub use output::{AktorCloseAsync, AktorCloseOutput, AktorCloseSync};
#[cfg(feature = "transport")]
pub use worker_start::variants as AktorWebWorkerStart;

use alloc::{string::String, vec::Vec};
use core::convert::Infallible;
use er::*;
#[cfg(feature = "transport")]
use pakke::{Encode, Pak, PakError, Reader, Writer};

#[cfg(any(aktor_shared_group, feature = "local"))]
use crate::report::Stored;

#[cfg(any(aktor_shared_group, feature = "local"))]
pub(crate) use internal::{ActorId, AktorGroupError};

#[cfg(any(aktor_shared_group, feature = "local"))]
mod internal {
    use super::*;

    #[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
    pub struct ActorId(pub(crate) usize);

    #[derive(Clone, Er)]
    pub enum AktorGroupError {
        NotStarted,
        Stopping,
        Stopped,
        ShutdownTaken,
        ListenerTaken,
        #[cfg(aktor_tokio)]
        NoDefaultRuntime,
    }
}

#[cfg(any(aktor_shared_group, feature = "local"))]
#[cfg_attr(feature = "transport", derive(pakke::Pak))]
#[derive(Clone, Copy, PartialEq, Eq, Er)]
pub enum AktorSetupError {
    InvalidCapacity(usize),
    ZeroInterval,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AktorAtStop {
    /// Skip queued work. Poll a running task one last time so a bell or `aktor_latest` can return
    /// `Stopped`, then drop the future. An actor can drop its jobs without that last poll.
    ///
    /// Blocking code has to return on its own. The next wait on a bell or `aktor_latest` returns `Stopped`.
    CanBeCut,
    /// Like `CanBeCut`, except aktor starts queued work and polls async code at least once.
    /// The owner can refuse new work.
    MustStart,
    /// Wait up to the shutdown deadline, even for a save you start in `end`.
    ///
    /// After `end` the actor can refuse new jobs as soon as the last job finishes. Once `on_close` runs,
    /// you can't start another job.
    /// A wait on an empty bell or `aktor_latest` returns `Stopped` as soon as you request a stop.
    MustFinish,
    /// For a thread blocked on stdin or a hung drive. Request a stop and run `end` without waiting for the body.
    /// `StillRunning` in `end` is normal here and doesn't count as a failure.
    ///
    /// On an actor's job this is the same as `CanBeCut`. A blocking job holds up the whole actor.
    CantStop,
}

/// How the app or runner responds when a thread, task or actor job ends without a stop request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AktorIfItEnds {
    /// Keep the app or runner open. Handle errors in `end` or read the answer. Aktor reports unread errors to `on_failure`.
    /// The close report includes any `MustFinish` that fails during shutdown.
    OwnerGoesOn,
    /// Close the app or runner with the result of the work. During startup, aktor waits for `start` to return first.
    OwnerCloses,
    /// Close with an error even on success, like an HTTP server that should run forever.
    OwnerFails,
}

#[cfg(any(aktor_threads, feature = "bevy", feature = "local"))]
#[derive(Clone, Copy)]
pub struct JobRules {
    pub at_stop: AktorAtStop,
    pub if_it_ends: AktorIfItEnds,
    pub caller: &'static core::panic::Location<'static>,
}
#[cfg(any(aktor_threads, feature = "bevy", feature = "local"))]
impl JobRules {
    pub fn failure_stops_owner(self) -> bool {
        match self.if_it_ends {
            AktorIfItEnds::OwnerGoesOn => false,
            AktorIfItEnds::OwnerCloses | AktorIfItEnds::OwnerFails => true,
        }
    }

    pub fn failure_counts(self, closing: bool) -> bool {
        self.failure_stops_owner() || (closing && self.at_stop == AktorAtStop::MustFinish)
    }
}

#[cfg(any(aktor_shared_group, feature = "local"))]
pub(crate) mod execution {
    #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
    pub enum AktorExecution {
        TokioThread,
        TokioTask,
        TokioLocal,
        StdThread,
        Task,
        Local,
        BrowserLocal,
        BrowserThread,
        BrowserShared,
        BrowserWebWorker,
        EmbassyLocal,
        EmbassyCrossCore,
        BevyLocal,
        BevyTask,
        Custom,
    }
}
#[cfg(any(aktor_shared_group, feature = "local"))]
pub(crate) use execution::AktorExecution;

/// The page sends `Config` to the worker. `Start` describes the worker's reply, e.g. `TryOpened<Version, OpenError>`.
#[cfg(feature = "transport")]
#[diagnostic::on_unimplemented(
    message = "`{Self}` doesn't implement `AktorWebWorkerContract`",
    label = "needs `impl AktorWebWorkerContract for {Self}`",
    note = "set `Config` to the type the page sends and `Start` to the worker's startup result type"
)]
pub trait AktorWebWorkerContract: Sized + 'static {
    type Config: Pak + 'static;
    type Start: worker_start::Start;

    /// Every worker built from this crate includes this state's functions by default.
    /// Use `cfg!(feature = "database-worker")` here to include them in just one.
    const SERVED: bool = true;
}

#[cfg(aktor_shared_group)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AktorProcess {
    /// Return the close report to all waiters and keep the process alive.
    KeepRunning,
    /// Exit after `on_close`. `close_now().await` never returns.
    #[cfg(not(target_family = "wasm"))]
    Exit,
}

/// The result of closing an app or runner. Print the `String` for the full report.
pub type AktorClosed = Result<(), (AktorCloseError, String)>;

#[derive(Clone, PartialEq, Eq, Er)]
pub struct AktorCloseError {
    /// Names of actors, threads and tasks that might still be running. Don't reuse their resources yet.
    /// A `CantStop` thread can keep running without appearing here.
    pub still_running: Vec<String>,
    /// Actors, threads and tasks that failed the close for reasons other than a timeout.
    /// A name can appear in both lists. An actor that timed out and stopped can be in neither.
    pub broke: Vec<String>,
}

#[cfg(any(aktor_shared_group, feature = "local"))]
#[derive(Clone)]
pub struct CloseRecord {
    pub(crate) failures: Vec<RecordedFailure>,
    pub(crate) actors: Vec<AktorOutcome>,
    pub(crate) hanging: Vec<String>,
    #[cfg(aktor_shared_group)]
    pub(crate) forgotten: usize,
    #[cfg(aktor_shared_group)]
    pub(crate) runner: Option<er::ErSrcLocation>,
    pub(crate) ended: Option<String>,
}
#[cfg(any(aktor_shared_group, feature = "local"))]
shows! {
    [] CloseRecord;
}

#[cfg(any(aktor_shared_group, feature = "local"))]
pub(crate) struct Recorder {
    pub root: ActorId,
    #[cfg(aktor_shared_group)]
    pub is_runner: bool,
    #[cfg(aktor_shared_group)]
    pub publication_lost: bool,
    #[cfg(aktor_shared_group)]
    pub forgotten: usize,
    pub producer: core::num::NonZeroU128,
    pub stop_cause: Option<StopCause>,
    pub failures: Vec<RecordedFailure>,
    pub actors: Vec<AktorOutcome>,
    pub hanging: Vec<String>,
    pub started_at: Vec<(ActorId, er::ErSrcLocation)>,
    pub failed_starts: Vec<(ActorId, FailureId)>,
}

#[cfg(any(aktor_shared_group, feature = "local", feature = "std"))]
mod failure_id {
    #[derive(Clone, Copy, PartialEq, Eq, Hash)]
    pub struct FailureId {
        pub(super) producer: [u8; 16],
        pub(super) counter: core::num::NonZeroU64,
    }
    impl core::fmt::Debug for FailureId {
        fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
            let producer = u128::from_le_bytes(self.producer);
            write!(f, "FailureId({producer:032x}-{})", self.counter)
        }
    }
}

#[cfg(aktor_remote)]
pub use failure_id::FailureId;
#[cfg(all(
    not(aktor_remote),
    any(aktor_shared_group, feature = "local", feature = "std")
))]
pub(crate) use failure_id::FailureId;

#[cfg(feature = "transport")]
impl Encode for FailureId {
    type Bytes = alloc::vec::Vec<u8>;

    const MEMORY: usize = 0;

    fn encode_data(&self, writer: &mut Writer) -> Result<(), PakError> {
        writer.write(&self.producer)?;
        writer.write(&self.counter.get())
    }
}
#[cfg(feature = "transport")]
impl Pak for FailureId {
    fn decode_data(reader: &mut Reader<'_>) -> Result<Self, PakError> {
        let producer = reader.read()?;
        if producer == [0; 16] {
            return Err(PakError::new("a failure id's producer is zero"));
        }

        core::num::NonZeroU64::new(reader.read()?)
            .map(|counter| Self { producer, counter })
            .ok_or_else(|| PakError::new("a failure id's counter is zero"))
    }
}

#[cfg(feature = "std")]
static PRODUCER: portable_atomic::AtomicU128 = portable_atomic::AtomicU128::new(0);

/// Use this for `failure_ids` in `AktorLocalAppSetup`. Each process has its own random ID.
#[cfg(feature = "std")]
pub fn aktor_failure_ids() -> core::num::NonZeroU128 {
    FailureId::producer()
}

#[cfg(feature = "std")]
impl FailureId {
    pub fn producer() -> core::num::NonZeroU128 {
        use core::num::NonZeroU128;
        use portable_atomic::Ordering;

        loop {
            let existing = PRODUCER.load(Ordering::Acquire);
            #[cfg(unix)]
            let process = std::process::id();
            if let Some(existing) = NonZeroU128::new(existing) {
                #[cfg(unix)]
                if existing.get() as u32 == process {
                    return existing;
                }
                #[cfg(not(unix))]
                return existing;
            }

            let candidate = loop {
                let mut bytes = [0; 16];
                getrandom::fill(&mut bytes).expect("system entropy for failure IDs");
                // A fork inherits both atomics, so give the forked process its own identity.
                #[cfg(unix)]
                bytes[..4].copy_from_slice(&process.to_le_bytes());
                let value = u128::from_le_bytes(bytes);
                if let Some(value) = NonZeroU128::new(value) {
                    break value;
                }
            };
            if PRODUCER
                .compare_exchange(
                    existing,
                    candidate.get(),
                    Ordering::AcqRel,
                    Ordering::Acquire,
                )
                .is_ok()
            {
                return candidate;
            }
        }
    }
}
#[cfg(any(aktor_shared_group, feature = "local"))]
impl FailureId {
    pub(crate) fn next(producer: core::num::NonZeroU128) -> Self {
        use portable_atomic::{AtomicU64, Ordering};

        static NEXT: AtomicU64 = AtomicU64::new(1);
        let id = NEXT
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |id| id.checked_add(1))
            .expect("failure IDs exhausted");
        let producer = producer.get().to_le_bytes();
        Self {
            producer,
            counter: core::num::NonZeroU64::new(id).expect("failure IDs start at one"),
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, ErFormat)]
pub enum AktorWentError<E = Infallible> {
    /// Your own error (the top error for an `ErResult`). The `String` has the full report.
    Failed(#[er(fmt_skip)] E),
    /// You or the owner cancelled the work, possibly before startup. The work has stopped.
    Stopped,
    /// Startup failed or the owner refused `MustStart` or `MustFinish` work. Aktor reports unread errors to the app.
    NeverRan,
    /// A panic, interrupted `MustFinish` work or a successful return without calling `opened` in `aktor_open`.
    Crashed,
    /// The owner stopped waiting. The work may still be running, so don't reopen the device yet.
    StillRunning,
}
impl<E> core::error::Error for AktorWentError<E> {
    fn source(&self) -> Option<&(dyn core::error::Error + 'static)> {
        match self {
            Self::Stopped => Some(&crate::quit::AktorStop),
            // Only the report distinguishes a normal `CantStop` from a save that ran out of time.
            Self::StillRunning => None,
            Self::Failed(_) | Self::NeverRan | Self::Crashed => None,
        }
    }
}

#[cfg(any(aktor_shared_group, feature = "local"))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StopCause {
    Requested,
    #[cfg(any(
        aktor_threads,
        feature = "bevy",
        aktor_browser_local,
        feature = "local"
    ))]
    Retired(ActorId),
    Failure(FailureId),
    StartupFailure(FailureId),
}
#[cfg(any(aktor_shared_group, feature = "local"))]
impl StopCause {
    pub fn of(failure: FailureId, startup: bool, counts: bool) -> Self {
        match (startup, counts) {
            (true, _) => Self::StartupFailure(failure),
            (false, true) => Self::Failure(failure),
            (false, false) => Self::Requested,
        }
    }
}

#[cfg(any(aktor_shared_group, feature = "local"))]
#[derive(Clone, ErFormat)]
#[er(no_new)]
pub(crate) struct Delivery(
    pub(crate) FailureId,
    #[er(fmt_skip)] portable_atomic_util::Arc<dyn Recorded>,
);

#[cfg(any(aktor_shared_group, feature = "local"))]
pub(crate) trait Recorded: Send + Sync {
    fn report(&self) -> alloc::string::String;

    #[cfg(all(any(feature = "local", aktor_threads), not(target_has_atomic = "ptr")))]
    fn snapshot(&self) -> ErSnapshot;

    #[cfg(all(any(feature = "local", aktor_threads), target_has_atomic = "ptr"))]
    fn branch(&self) -> ErBranch;
}
#[cfg(any(aktor_shared_group, feature = "local"))]
impl<E: core::error::Error + Send + Sync + 'static> Recorded for Stored<E> {
    fn report(&self) -> alloc::string::String {
        crate::report::text(self.er_snapshot())
    }

    #[cfg(all(any(feature = "local", aktor_threads), not(target_has_atomic = "ptr")))]
    fn snapshot(&self) -> ErSnapshot {
        self.er_snapshot()
    }

    #[cfg(all(any(feature = "local", aktor_threads), target_has_atomic = "ptr"))]
    fn branch(&self) -> ErBranch {
        self.into_er_branch()
    }
}

#[cfg(any(feature = "local", aktor_threads))]
pub(crate) fn below<E: core::error::Error + 'static>(
    parent: impl Into<ErTree<E>>,
    failure: &dyn Recorded,
) -> ErTree<E> {
    #[cfg(target_has_atomic = "ptr")]
    return parent.into().er_add(failure.branch());
    #[cfg(not(target_has_atomic = "ptr"))]
    return parent.into().er_save("the crash", failure.snapshot());
}

#[cfg(any(aktor_shared_group, feature = "local"))]
impl Delivery {
    pub(crate) fn new(id: FailureId, failure: impl Recorded + 'static) -> Self {
        let failure: alloc::boxed::Box<dyn Recorded> = alloc::boxed::Box::new(failure);
        Self(id, failure.into())
    }

    pub(crate) fn report(&self) -> alloc::string::String {
        self.1.report()
    }

    #[cfg(any(feature = "local", aktor_threads))]
    pub(crate) fn failure(&self) -> &dyn Recorded {
        &*self.1
    }
}

#[cfg(any(aktor_shared_group, feature = "local"))]
impl PartialEq for Delivery {
    fn eq(&self, other: &Self) -> bool {
        self.0 == other.0
    }
}
#[cfg(any(aktor_shared_group, feature = "local"))]
impl Eq for Delivery {}

/// Passed to `on_failure` along with the full report.
#[cfg(any(aktor_shared_group, feature = "local"))]
#[derive(Clone, PartialEq, Er)]
#[er(no_new)]
pub struct AktorFailure {
    /// Name of the actor, thread or task that failed, including inside a runner. Empty if unnamed.
    pub name: String,
    pub what: AktorWhat,
    pub how: AktorHow,
    /// Where you started the work or runner. `CallAfterClose` points to the call site.
    pub line: Option<&'static core::panic::Location<'static>>,
    /// When aktor made this report. `on_failure` can run much later, e.g. when you drop an unread reply.
    #[cfg(aktor_instant)]
    #[er(fmt_skip)]
    pub at: crate::AktorInstant,
    pub panicked: bool,
    /// Where the panic happened. `None` if your panic hook replaced aktor's without calling it.
    pub panicked_at: Option<AktorPlace>,
}

/// Prints like `src/pump.rs:248:17`.
#[cfg(any(aktor_shared_group, feature = "local"))]
#[cfg_attr(feature = "transport", derive(pakke::Pak))]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AktorPlace {
    pub file: String,
    pub line: u32,
    pub column: u32,
}

#[cfg(any(aktor_shared_group, feature = "local"))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AktorHow {
    /// Your code returned an error.
    Failed,
    NeverRan,
    /// A panic or a forced stop.
    Crashed,
    /// Still running at the deadline.
    StillRunning,
}

#[cfg(any(aktor_shared_group, feature = "local"))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AktorWhat {
    Actor,
    Job,
    Thread,
    Task,
    Runner,
    /// A closed actor in the app can't reply. Awaiting the call can hang forever.
    CallAfterClose,
    /// An error from the app itself, e.g. a late error from `close_with`.
    App,
}

#[cfg(any(aktor_shared_group, feature = "local"))]
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct RecordedFailure {
    pub id: FailureId,
    pub(crate) delivery: Delivery,
    pub source: AktorFailureSource,
    pub line: Option<er::ErSrcLocation>,
    pub uncounted: Option<Uncounted>,
    pub overdue: Overdue,
    pub verdict: crate::report::Verdict,
}

#[cfg(any(aktor_shared_group, feature = "local"))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Uncounted {
    WhileClosing,
    PassedOn,
    #[cfg(any(aktor_threads, feature = "bevy", feature = "local"))]
    BehindAnother,
    #[cfg(aktor_dedicated)]
    Note,
}

#[cfg(any(aktor_shared_group, feature = "local"))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Overdue {
    No,
    #[cfg(aktor_works)]
    Running,
    Unsaved,
    LastInput,
    Dependency,
}

#[cfg(any(aktor_shared_group, feature = "local"))]
#[derive(Clone, Er, PartialEq, Eq)]
pub enum AktorFailureSource<Id = ActorId> {
    Actor {
        #[er(fmt_skip)]
        id: Id,
        name: String,
        kind: crate::AktorExecution,
        phase: AktorPhase,
    },
    #[cfg(aktor_works)]
    Thread {
        name: String,
        kind: crate::AktorExecution,
        at: AktorAt,
    },
    #[cfg(any(aktor_works, feature = "local"))]
    Task {
        name: String,
        kind: crate::AktorExecution,
        at: AktorAt,
    },
    #[cfg(aktor_dedicated)]
    Runner,
    AppFailed {
        error_type: &'static str,
    },
    GroupDriver,
    ShutdownCallback,
}

#[cfg(any(aktor_shared_group, feature = "local"))]
#[derive(Clone, Er, PartialEq, Eq)]
pub enum AktorPhase {
    Start,
    Call {
        name: alloc::borrow::Cow<'static, str>,
        #[er(fmt_skip)]
        caller: Option<&'static core::panic::Location<'static>>,
    },
    Interval,
    Background,
    Runner,
    #[cfg(feature = "std")]
    Turn,
    End,
    Drop,
    #[cfg(any(aktor_threads, feature = "bevy", aktor_browser_local))]
    Join,
    #[cfg(aktor_browser_workers)]
    Worker(AktorWorkerPhase),
}

/// How long to wait for an app or runner to close.
#[cfg(any(aktor_shared_group, feature = "local"))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AktorLimit {
    /// Wait indefinitely. Use `running()` to see which tasks, threads and actors are still running.
    Wait,
    /// All actors share one deadline. A stuck actor can use up all the time before other actors run `end`.
    /// `on_close` has its own limit of the same duration (one second if you passed zero).
    For(core::time::Duration),
}

#[cfg(any(aktor_shared_group, feature = "local"))]
impl AktorLimit {
    pub(crate) fn duration(self) -> Option<core::time::Duration> {
        match self {
            Self::Wait => None,
            Self::For(duration) => Some(duration),
        }
    }
}

/// Prints like `save drawing (thread from src/save.rs:12:5) in its end, asked to stop 12 s ago`.
#[cfg(any(aktor_shared_group, feature = "local"))]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AktorRunning {
    pub name: String,
    pub what: AktorWhat,
    pub line: Option<&'static core::panic::Location<'static>>,
    pub at: AktorAt,
    /// Time of the first stop request, or `Some(())` on a platform without a clock.
    pub stopping: Option<crate::AktorInstant>,
    /// `Some` for threads, tasks and jobs.
    pub at_stop: Option<AktorAtStop>,
}

#[cfg(any(aktor_shared_group, feature = "local"))]
#[derive(Clone, Copy, ErFormat, PartialEq, Eq)]
pub enum AktorAt {
    Start,
    Body,
    OnStop,
    Drop,
    End,
}

#[cfg(aktor_browser_workers)]
#[derive(Clone, Copy, ErFormat, PartialEq, Eq)]
pub enum AktorWorkerPhase {
    Setup,
    Transport,
    Cleanup,
}

#[cfg(any(aktor_shared_group, feature = "local"))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum InitState {
    NeverEntered,
    Entered,
    Ready,
    Unknown,
}

#[cfg(any(aktor_shared_group, feature = "local"))]
#[derive(Clone, Copy, ErFormat, PartialEq, Eq)]
pub(crate) enum OwnerExit {
    Released,
    Terminated,
    StillRunning,
    LeftRunning,
    LeftRunningBeforeEnd,
    EndNotStarted,
}

#[cfg(any(aktor_shared_group, feature = "local"))]
#[derive(Clone, Copy)]
pub(crate) struct OwnerOutcome {
    pub retirement: OwnerExit,
    pub init: InitState,
    pub ran_past_grace: bool,
}

#[cfg(any(aktor_shared_group, feature = "local"))]
#[derive(Clone, Debug)]
pub(crate) struct AktorOutcome {
    pub id: ActorId,
    pub name: String,
    pub owner: Option<AktorOwnerOutcome>,
    pub stopping: Option<crate::AktorInstant>,
    pub kind: crate::AktorExecution,
    pub init: InitState,
}

#[cfg(any(aktor_shared_group, feature = "local"))]
#[derive(Clone, Copy, Debug)]
pub(crate) struct AktorOwnerOutcome {
    pub retirement: OwnerExit,
    pub ran_past_grace: bool,
}

#[cfg(any(aktor_shared_group, feature = "local"))]
mod prepared {
    use crate::setup::AktorMode;
    use alloc::{boxed::Box, string::String, vec::Vec};
    use core::time::Duration;

    pub(crate) use crate::setup::LaunchError;

    /// The actor keeps `state`. You get `opened` alongside the handle.
    pub struct AktorOpened<S, R> {
        pub state: S,
        pub opened: R,
    }
    shows! {
        [S, R] AktorOpened<S, R>;
    }

    /// Set the hooks you need and write `..AktorHooks::NONE` for the rest.
    pub struct AktorHooks<S: 'static, Kind: AktorMode> {
        pub intervals: Vec<AktorInterval<S, Kind>>,
        /// To time calls, start a timer in `Some(Box::new(|state: &mut Lobby, call: AktorOperation| ..))`
        /// and stop the timer in `after_each`.
        pub before_each: Option<Box<Kind::Each<S>>>,
        pub after_each: Option<Box<Kind::Each<S>>>,
        /// Runs after startup, after each call and at the time you return with `AktorNext::At`.
        pub turn: Option<fn(&mut S) -> AktorNext>,
    }

    /// A queued call runs before an extra `turn`. The usual `turn` after the call runs either way.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub enum AktorNext {
        Now,
        /// With a deadline in the past, aktor runs `turn` again immediately. Repeating this can keep a core busy.
        #[cfg(aktor_instant)]
        At(crate::AktorInstant),
        AfterCall,
    }

    pub struct AktorInterval<S: 'static, Kind: AktorMode> {
        pub(crate) every: Duration,
        pub(crate) run: Box<Kind::Interval<S>>,
    }

    pub struct AktorNew<S: 'static, Start, Kind: AktorMode, End = (), Signature = ()> {
        pub name: String,
        pub kind: Kind,
        pub start: Start,
        pub end: <() as crate::setup::EndCallback<End, (S, Signature)>>::Function,
    }

    pub struct AktorConfigured<S: 'static, Start, Kind: AktorMode, End, Signature> {
        pub(crate) name: String,
        pub(crate) kind: Kind,
        pub(crate) start: Start,
        pub(crate) end: <() as crate::setup::EndCallback<End, Signature>>::Function,
        pub(crate) hooks: AktorHooks<S, Kind>,
        pub(crate) capacity: usize,
    }
}
#[cfg(any(aktor_shared_group, feature = "local"))]
pub use prepared::*;

pub type AktorMsg = alloc::borrow::Cow<'static, str>;
