#[cfg(any(aktor_shared_group, feature = "local"))]
pub(crate) mod group;
pub mod output;
#[cfg(feature = "transport")]
pub(crate) mod worker_start;
#[cfg(any(aktor_threads, feature = "bevy", feature = "local"))]
pub(crate) use output::AktorCleanupFailure;
pub use output::AktorJobOutput;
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

/// What a stop does to a thread, a task or an actor's job.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AktorAtStop {
    /// Dropped at its next await. When it hasn't started yet it never does.
    ///
    /// Async code gets polled once more before that, so its bells and slots can still say `Stopped`. Code that blocks
    /// can't be dropped, there the next wait on a bell or a slot says it.
    CanBeCut,
    /// Runs until it's done or the grace is over, for a save. From `on_close` on it's too late to start one, and for
    /// an actor's job when the actor's `end` is through. What `end` starts shares its grace.
    ///
    /// Once it's stopped, a wait on an empty bell or slot says `Stopped` right away.
    MustFinish,
    /// Nobody can wake it, like a read on stdin or a hung drive. It hears the stop like the others, but the close
    /// never waits for it. When it's still in there its `end` gets `StillRunning`, and that's no failure.
    ///
    /// For an actor's job it's the same as `CanBeCut`, one that blocks holds up its whole actor.
    CantStop,
}

#[cfg(any(aktor_shared_group, feature = "local"))]
pub(crate) mod execution {
    #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
    pub enum AktorExecution {
        TokioThread,
        TokioTask,
        TokioLocal,
        StdThread,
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

/// Write this once next to the worker's state. The page and the worker share it, so a wrong config or ready payload
/// is a compile error.
#[cfg(feature = "transport")]
#[diagnostic::on_unimplemented(
    message = "`{Self}` isn't a worker's state yet",
    label = "needs `impl AktorWebWorkerContract for {Self}`",
    note = "it says what the page sends along as `Config` and how the worker comes up with `Start`"
)]
pub trait AktorWebWorkerContract: Sized + 'static {
    type Config: Pak + 'static;
    type Start: worker_start::Start;

    /// Every worker built from this crate carries the functions of this state, also when it serves another one.
    /// With several workers give each its Cargo feature and write `cfg!(feature = "database-worker")` here.
    const SERVED: bool = true;
}

/// What happens to the process when your app is closed.
#[cfg(aktor_shared_group)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AktorProcess {
    /// Return the close report to anyone waiting and keep the process alive.
    KeepRunning,
    /// After `on_close` the process exits, so you never get past `close_now().await`.
    #[cfg(not(target_family = "wasm"))]
    Exit,
}

/// How your app or runner closed, once it's over. The `String` is the report.
pub type AktorClosed = Result<(), (AktorCloseError, String)>;

/// Your app or runner didn't close fine. The report next to it says why.
#[derive(Clone, PartialEq, Eq, Er)]
pub struct AktorCloseError {
    /// The threads, tasks and actors that still run, so leave alone what they use. A `CantStop` that's still in its
    /// body isn't in here, nobody waits for that one.
    pub still_running: Vec<String>,
    /// Who crashed, returned an error or never got to run. Somebody can be in both lists, and one that only ran out
    /// of time and is gone is in neither.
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

/// Random `failure_ids` for `AktorLocalMainSetup`, so failure IDs from this process don't collide with others.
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

#[derive(Clone, Copy, PartialEq, Eq, Er)]
pub enum AktorJobError<E = Infallible> {
    /// What your job returned. Print the `String` next to it, that has all of it.
    Failed(#[er(fmt_skip)] E),
    /// A `MustFinish` that came too late, its actor was through with its `end`.
    NeverRan,
    /// It panicked, or a `MustFinish` got cut. The report beside it says which.
    Crashed,
    /// You aborted it, or its actor closed and it wasn't a `MustFinish`. It may never have started.
    Stopped,
}

/// What went wrong with a thread or a task, from [`AktorWent::into_result`](crate::AktorWent::into_result).
#[cfg(aktor_works)]
#[derive(Clone, Copy, PartialEq, Eq, Er)]
pub enum AktorWentError<E = Infallible> {
    /// What your body returned, from an `ErResult` only the top one. Print the `String` next to it, that has all of it.
    Failed(#[er(fmt_skip)] E),
    /// It didn't get a thread, or it's a `MustFinish` and its app or runner was closed already.
    NeverRan,
    /// It panicked, or a `MustFinish` got cut. The report beside it says which.
    Crashed,
    /// Its app or runner closes and it's still in there, so don't open the same device again.
    StillRunning,
}

#[cfg(any(aktor_shared_group, feature = "local"))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StopCause {
    Requested,
    #[cfg(any(aktor_threads, feature = "bevy", aktor_browser_local))]
    Retired(ActorId),
    Failure(FailureId),
    StartupFailure(FailureId),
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

/// What broke, for your `on_failure`. The report next to it has all of it.
#[cfg(any(aktor_shared_group, feature = "local"))]
#[derive(Clone, PartialEq, Er)]
#[er(no_new)]
pub struct AktorFailure {
    /// What you called it when you started it. For a runner it's who broke in there, and it's empty when that
    /// has no name.
    pub name: String,
    pub what: AktorWhat,
    pub how: AktorHow,
    /// Where you started it. For a call it's where you called.
    pub line: Option<&'static core::panic::Location<'static>>,
    /// When it broke. You can hear of it later, like when nobody asked for a thread's `result()`.
    #[cfg(aktor_instant)]
    #[er(fmt_skip)]
    pub at: crate::AktorInstant,
    pub panicked: bool,
    /// Where it panicked. It's `None` when you set a panic hook after your app started and that one doesn't call the
    /// hook that was there.
    pub panicked_at: Option<AktorPlace>,
}

/// A line in somebody's code, it prints like `src/pump.rs:248:17`.
#[cfg(any(aktor_shared_group, feature = "local"))]
#[cfg_attr(feature = "transport", derive(pakke::Pak))]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AktorPlace {
    pub file: String,
    pub line: u32,
    pub column: u32,
}

/// What happened to it, in the words of `AktorWent`.
#[cfg(any(aktor_shared_group, feature = "local"))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AktorHow {
    /// Your code returned an error.
    Failed,
    /// It never got to your code.
    NeverRan,
    /// It panicked, or it was cut.
    Crashed,
    /// It should be through and isn't.
    StillRunning,
}

#[cfg(any(aktor_shared_group, feature = "local"))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AktorWhat {
    Actor,
    Thread,
    Task,
    Runner,
    /// The actor is closed, so whoever called it waits forever.
    CallAfterClose,
    /// The app itself, like an error that `main` closed it with after somebody quit.
    App,
}

#[cfg(any(aktor_shared_group, feature = "local"))]
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct RecordedFailure {
    pub id: FailureId,
    pub(crate) delivery: Delivery,
    pub source: AktorFailureSource,
    pub uncounted: Option<Uncounted>,
    pub overdue: Overdue,
    pub verdict: crate::report::Verdict,
}

#[cfg(any(aktor_shared_group, feature = "local"))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Uncounted {
    WhileClosing,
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
    /// The actor wasn't late, the newest input of a `latest()` or a pushed call never ran.
    LastInput,
    /// The actor wasn't late, what it waited for closed.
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
    #[cfg(aktor_works)]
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

#[cfg(aktor_works)]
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

/// What to do with an actor that isn't done when its grace is over, because a call or its `end` hangs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AktorStuck {
    /// Drop the call it hangs in, run `end` and close the next one. Code that blocks can't be dropped, it keeps
    /// running and the report says so. A Web Worker is terminated right there, also when it blocks, and then its
    /// `end` doesn't run.
    Cancel,
    /// Wait for it until there's only time left for `on_close`. For a writer, so its database isn't closed under it.
    Leave,
}

#[cfg(any(aktor_shared_group, feature = "local"))]
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Cut {
    /// Only the call it hangs in, `end` comes next and gets a grace of its own.
    Call,
    All,
    /// Nobody waits for the actor after this one.
    #[cfg(aktor_shared_group)]
    Last,
}
#[cfg(any(aktor_shared_group, feature = "local"))]
impl Cut {
    pub fn ends(cut: Option<Self>) -> bool {
        match cut {
            None | Some(Self::Call) => false,
            Some(Self::All) => true,
            #[cfg(aktor_shared_group)]
            Some(Self::Last) => true,
        }
    }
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

    /// `state` stays with the actor, and you get `opened` next to its handle when you start it.
    pub struct AktorOpened<S, R> {
        pub state: S,
        pub opened: R,
    }
    shows! {
        [S, R] AktorOpened<S, R>;
    }

    /// Set the ones you need and write `..AktorHooks::NONE` for the rest.
    pub struct AktorHooks<S: 'static, Kind: AktorMode> {
        pub intervals: Vec<AktorInterval<S, Kind>>,
        /// `Some(Box::new(|state: &mut Lobby, call: AktorOperation| ..))`, like for measuring your calls.
        pub before_each: Option<Box<Kind::Each<S>>>,
        pub after_each: Option<Box<Kind::Each<S>>>,
        /// Runs after the start, after every call before the next one, and when the time it gave you is up.
        pub turn: Option<fn(&mut S) -> AktorNext>,
    }

    /// When the `turn` of an actor wants to run again. It always does after a call, and a call that waits goes first.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub enum AktorNext {
        /// It has more to do.
        Now,
        /// It runs right away for a time that's over, so say a later one when you've done what was due.
        #[cfg(aktor_instant)]
        At(crate::AktorInstant),
        AfterCall,
    }

    pub struct AktorInterval<S: 'static, Kind: AktorMode> {
        pub(crate) every: Duration,
        pub(crate) run: Box<Kind::Interval<S>>,
    }

    // No builders except `.capacity(n)` and `.hooks(..)` since almost nobody sets those.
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
