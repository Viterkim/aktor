#[cfg(any(aktor_shared_group, feature = "local"))]
pub(crate) mod group;
pub mod output;
#[cfg(any(
    aktor_dedicated,
    feature = "bevy",
    feature = "embassy_cross_core",
    all(
        feature = "wasm_threads",
        target_family = "wasm",
        target_feature = "atomics"
    )
))]
pub(crate) use output::AktorCleanupError;
#[cfg(any(aktor_shared_group, feature = "local"))]
pub(crate) use output::AktorCleanupFailure;
pub use output::AktorJobOutput;
pub use output::AktorShutdownOutput;
pub use output::{AktorShutdownAsync, AktorShutdownSync};

#[cfg(any(aktor_shared_group, feature = "local"))]
use alloc::string::String;
use alloc::{boxed::Box, vec::Vec};
use core::convert::Infallible;
use er::*;

#[cfg(any(aktor_shared_group, feature = "local"))]
pub(crate) use internal::ActorId;
pub(crate) use internal::AktorGroupError;

mod internal {
    use super::*;

    #[cfg(any(aktor_shared_group, feature = "local"))]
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
        StartFailed { report: Box<AktorShutdownReport> },
    }
}

#[cfg_attr(feature = "transport", derive(aktor_macros::AktorData))]
#[derive(Clone, Copy, PartialEq, Eq, Er)]
pub enum AktorSetupError {
    InvalidCapacity(usize),
    InvalidByteBudget(usize),
    ZeroInterval,
}

/// Whether a background job has to finish before `end` or can be dropped on stop.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AktorJob {
    FinishBeforeEnd,
    DropAtStop,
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

/// Write this once next to the worker's state. The page and worker use the same contract,
/// so sending the wrong config or returning the wrong ready payload is a compile error.
pub trait AktorWorkerContract: 'static {
    type State: 'static;
    type Role: 'static;
    type Config: AktorData + 'static;
    type Ready: AktorData + 'static;
    type StartError: AktorData + 'static;
}

#[derive(Clone, Er)]
#[non_exhaustive]
pub struct AktorShutdownError;

/// What happens to the process when a native app closes.
#[cfg(all(aktor_shared_group, not(target_family = "wasm")))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AktorProcess {
    /// Return the close report to anyone waiting and keep the process alive.
    KeepRunning,
    /// The report goes to `on_close`, then the process exits and no code after the close runs.
    End,
}

/// Final report passed to `on_close` and returned by `wait_until_closed()`.
#[derive(Clone)]
pub struct AktorShutdownReport {
    pub(crate) failures: Vec<AktorFailure>,
    #[cfg(any(aktor_shared_group, feature = "local"))]
    pub(crate) actors: Vec<AktorOutcome>,
    /// The actor that finished by itself, which closed the rest.
    #[cfg(any(aktor_shared_group, feature = "local"))]
    pub(crate) ended: Option<String>,
}

#[cfg(any(aktor_shared_group, feature = "local"))]
pub(crate) struct Recorder {
    pub root: ActorId,
    #[cfg(aktor_shared_group)]
    pub publication_lost: bool,
    #[cfg(aktor_host_producer)]
    pub producer: core::num::NonZeroU128,
    pub stop_cause: Option<StopCause>,
    pub failures: Vec<AktorFailure>,
    pub actors: Vec<AktorOutcome>,
}

mod failure_id {
    #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
    pub struct FailureId {
        pub(super) producer: [u8; 16],
        pub(super) counter: core::num::NonZeroU64,
    }
}

#[cfg(feature = "remote")]
pub use failure_id::FailureId;
#[cfg(not(feature = "remote"))]
pub(crate) use failure_id::FailureId;

impl crate::data::AktorData for FailureId {
    const MEMORY: usize = 0;

    fn encode_data(&self, writer: &mut crate::data::Writer) -> Result<(), crate::data::DataError> {
        writer.write(&self.producer)?;
        writer.write(&self.counter.get())
    }

    fn decode_data(reader: &mut crate::data::Reader<'_>) -> Result<Self, crate::data::DataError> {
        let producer = reader.read()?;
        if producer == [0; 16] {
            return Err(crate::data::DataReason::ZeroFailureId.into());
        }
        core::num::NonZeroU64::new(reader.read()?)
            .map(|counter| Self { producer, counter })
            .ok_or_else(|| crate::data::DataReason::ZeroFailureId.into())
    }
}

#[cfg(any(aktor_shared_group, feature = "local"))]
#[cfg(not(aktor_host_producer))]
static PRODUCER: portable_atomic::AtomicU128 = portable_atomic::AtomicU128::new(0);

#[cfg(any(aktor_shared_group, feature = "local"))]
impl FailureId {
    #[cfg(not(aktor_host_producer))]
    fn producer() -> u128 {
        use portable_atomic::Ordering;
        let existing = PRODUCER.load(Ordering::Acquire);

        {
            #[cfg(unix)]
            let process = rustix::process::getpid().as_raw_nonzero().get() as u32;
            if existing != 0 {
                #[cfg(unix)]
                if existing as u32 == process {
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
                if value != 0 {
                    break value;
                }
            };
            match PRODUCER.compare_exchange(
                existing,
                candidate,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => candidate,
                Err(winner) => winner,
            }
        }
    }

    pub(crate) fn next(#[cfg(aktor_host_producer)] producer: core::num::NonZeroU128) -> Self {
        use portable_atomic::{AtomicU64, Ordering};

        static NEXT: AtomicU64 = AtomicU64::new(1);
        let id = NEXT
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |id| id.checked_add(1))
            .expect("failure IDs exhausted");
        #[cfg(aktor_host_producer)]
        let producer = producer.get().to_le_bytes();
        #[cfg(not(aktor_host_producer))]
        let producer = Self::producer().to_le_bytes();
        Self {
            producer,
            counter: core::num::NonZeroU64::new(id).expect("failure IDs start at one"),
        }
    }
}

/// Failure from a background job receipt (`handle.spawn(..)`). A job that didn't finish is
/// `Unfinished`, and panics or cuts show up in the close report.
#[derive(Clone, Copy, PartialEq, Eq, Er)]
pub enum AktorJobError<E = Infallible> {
    Application(#[er(fmt_skip)] E),
    Unfinished,
}

#[cfg(any(aktor_shared_group, feature = "local"))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StopCause {
    Requested,
    #[cfg(any(
        all(
            any(feature = "tokio", feature = "std_thread"),
            not(target_family = "wasm")
        ),
        feature = "bevy",
        aktor_browser_local
    ))]
    Retired(ActorId),
    Failure(FailureId),
    StartupFailure(FailureId),
}

#[derive(Clone, ErFormat)]
#[er(no_new)]
pub(crate) struct Delivery(
    pub(crate) FailureId,
    #[er(fmt_skip)] portable_atomic_util::Arc<Recorded>,
);

#[cfg_attr(not(any(aktor_shared_group, feature = "local")), derive(Clone, Copy))]
pub(crate) enum Recorded {
    #[cfg(any(aktor_shared_group, feature = "local"))]
    Group(crate::report::Stored<AktorFailureSource<()>>),
    #[cfg(feature = "local")]
    Owner(crate::report::Stored<AktorPhase>),
    #[cfg(feature = "local")]
    Local(crate::report::Stored<crate::local::OwnerError>),
    #[cfg(any(
        feature = "embassy_cross_core",
        all(
            feature = "wasm_threads",
            target_family = "wasm",
            target_feature = "atomics"
        )
    ))]
    CrossCore(crate::report::Stored<crate::cross_core::RunErr>),
}

impl Recorded {
    #[cfg(feature = "local")]
    pub fn owner(error: ErTree<AktorPhase>) -> Self {
        Self::Owner(error.into())
    }

    #[cfg(any(aktor_shared_group, feature = "local"))]
    pub fn report(&self) -> String {
        self.snapshot().er_report()
    }

    #[cfg(any(aktor_shared_group, feature = "local"))]
    pub fn snapshot(&self) -> ErSnapshot {
        match self {
            #[cfg(any(aktor_shared_group, feature = "local"))]
            Recorded::Group(error) => error.er_snapshot(),
            #[cfg(feature = "local")]
            Recorded::Owner(error) => error.er_snapshot(),
            #[cfg(feature = "local")]
            Recorded::Local(error) => error.er_snapshot(),
            #[cfg(any(
                feature = "embassy_cross_core",
                all(
                    feature = "wasm_threads",
                    target_family = "wasm",
                    target_feature = "atomics"
                )
            ))]
            Recorded::CrossCore(error) => error.er_snapshot(),
        }
    }

    pub(crate) fn below<E: core::error::Error + Send + Sync + 'static>(
        &self,
        parent: E,
    ) -> ErTree<E> {
        #[cfg(not(any(aktor_shared_group, feature = "local")))]
        match (*self, parent) {}

        #[cfg(all(
            any(aktor_shared_group, feature = "local"),
            not(target_has_atomic = "ptr")
        ))]
        return parent.er_save("report", self.snapshot());

        #[cfg(all(any(aktor_shared_group, feature = "local"), target_has_atomic = "ptr"))]
        match self {
            #[cfg(any(aktor_shared_group, feature = "local"))]
            Self::Group(error) => parent.er_add(error.clone()),
            #[cfg(feature = "local")]
            Self::Owner(error) => parent.er_add(error.clone()),
            #[cfg(feature = "local")]
            Self::Local(error) => parent.er_add(error.clone()),
            #[cfg(any(
                feature = "embassy_cross_core",
                all(
                    feature = "wasm_threads",
                    target_family = "wasm",
                    target_feature = "atomics"
                )
            ))]
            Self::CrossCore(error) => parent.er_add(error.clone()),
        }
    }
}

impl Delivery {
    #[cfg(any(aktor_shared_group, feature = "local"))]
    pub(crate) fn new(id: FailureId, failure: Recorded) -> Self {
        Self(id, portable_atomic_util::Arc::new(failure))
    }

    #[cfg(any(aktor_shared_group, feature = "local"))]
    pub(crate) fn report(&self) -> String {
        self.1.report()
    }

    pub(crate) fn failure(&self) -> &Recorded {
        &self.1
    }

    #[cfg(aktor_cross_core)]
    pub(crate) fn reported(
        receipt: Option<&Self>,
    ) -> (crate::delivery::AktorDeliveryError, alloc::string::String) {
        match receipt {
            Some(receipt) => (crate::delivery::AktorDeliveryError, receipt.report()),
            None => (
                crate::delivery::AktorDeliveryError,
                er_new!(crate::delivery::AktorDeliveryError).er_report(),
            ),
        }
    }
}

impl PartialEq for Delivery {
    fn eq(&self, other: &Self) -> bool {
        self.0 == other.0
    }
}
impl Eq for Delivery {}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct AktorFailure {
    pub id: FailureId,
    pub(crate) delivery: Delivery,
    pub source: AktorFailureSource,
}

#[cfg(any(aktor_shared_group, feature = "local"))]
#[derive(Clone, Er, PartialEq, Eq)]
pub(crate) enum AktorFailureSource<Id = ActorId> {
    Actor {
        #[er(fmt_skip)]
        id: Id,
        name: String,
        kind: crate::AktorExecution,
        phase: AktorPhase,
    },
    #[cfg(any(aktor_dedicated, feature = "bevy"))]
    ApplicationTask,
    AppFailed {
        error_type: &'static str,
    },
    GroupDriver,
    ShutdownCallback,
}

#[cfg(not(any(aktor_shared_group, feature = "local")))]
#[derive(Clone, Er, PartialEq, Eq)]
pub(crate) struct AktorFailureSource;

#[cfg(any(aktor_shared_group, feature = "local"))]
#[derive(Clone, Er, PartialEq, Eq)]
pub(crate) enum AktorPhase {
    Start,
    #[cfg(feature = "std")]
    Call {
        name: alloc::borrow::Cow<'static, str>,
        caller: Option<alloc::borrow::Cow<'static, str>>,
    },
    #[cfg(feature = "std")]
    Interval,
    Background,
    Runner,
    End,
    Drop,
    #[cfg(any(aktor_dedicated, feature = "bevy", aktor_browser_local))]
    Join,
    #[cfg(all(
        feature = "wasm_browser_workers",
        target_family = "wasm",
        target_os = "unknown"
    ))]
    Worker(AktorWorkerPhase),
}

#[cfg(all(
    feature = "wasm_browser_workers",
    target_family = "wasm",
    target_os = "unknown"
))]
#[derive(Clone, Copy, ErFormat, PartialEq, Eq)]
pub(crate) enum AktorWorkerPhase {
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
    EndNotStarted,
}

/// What shutdown does if an actor runs past its grace (`Kill` cuts it at the deadline, `Leave` waits up to the group deadline).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AktorStuck {
    Kill,
    Leave,
}

#[cfg(any(aktor_shared_group, feature = "local"))]
#[derive(Clone)]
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
    use super::AktorShutdownReport;
    use crate::setup::{AktorMode, Member, group::AktorSetupGroup};
    use alloc::{boxed::Box, string::String, vec::Vec};
    use core::time::Duration;

    pub(crate) use crate::setup::LaunchError;
    pub use crate::setup::{AktorBranch, AktorKind, AktorStart, AktorStartError};

    /// `state` stays with the actor, and you get `ready` back from `aktor_start` or `aktor_run`.
    pub struct AktorReady<S, R> {
        pub state: S,
        pub ready: R,
    }

    /// Run code on a timer or around every call. Use `..AktorHooks::NONE` for intervals alone.
    pub struct AktorHooks<S: 'static, Kind: AktorMode, Before = (), After = ()> {
        pub intervals: Vec<AktorInterval<S, Kind>>,
        pub before_each: Before,
        pub after_each: After,
    }

    pub struct AktorInterval<S: 'static, Kind: AktorMode> {
        pub(crate) every: Duration,
        pub(crate) run: Box<Kind::Interval<S>>,
    }

    // No builders except `.capacity(n)` and `.hooks(..)` since almost nobody sets those.
    /// Setup for one actor. Every field is required so `end` isn't skipped by accident.
    pub struct AktorNew<S: 'static, Start, Kind: AktorMode, End = (), Signature = ()> {
        pub name: String,
        pub kind: Kind,
        pub start: Start,
        pub end: <() as crate::setup::EndCallback<End, (S, Signature)>>::Function,
    }

    pub struct AktorConfigured<
        S: 'static,
        Start,
        Kind: AktorMode,
        End,
        Signature,
        Before = (),
        After = (),
    > {
        pub(crate) name: String,
        pub(crate) kind: Kind,
        pub(crate) start: Start,
        pub(crate) end: <() as crate::setup::EndCallback<End, Signature>>::Function,
        pub(crate) hooks: AktorHooks<S, Kind, Before, After>,
        pub(crate) capacity: usize,
    }

    #[cfg(all(
        any(feature = "std_thread", feature = "tokio"),
        not(target_family = "wasm")
    ))]
    #[derive(Clone, Copy, Debug)]
    pub struct AktorGrace {
        pub duration: Duration,
        pub process: crate::AktorProcess,
    }

    #[cfg(feature = "local")]
    pub struct AktorLocalGrace<Spawn = fn(crate::message::LocalFuture<'static, ()>)> {
        pub duration: Duration,
        pub spawn: Spawn,
    }

    pub struct AktorSetup<
        Setups: Member<Inputs = ()>,
        Shutdown,
        ShutdownOutput = (),
        Grace = <<Setups as Member>::Group as AktorSetupGroup>::Grace,
    >
    where
        Shutdown: FnOnce(AktorShutdownReport) -> ShutdownOutput,
    {
        #[cfg(aktor_host_producer)]
        pub producer: core::num::NonZeroU128,
        pub actors: Setups,
        pub on_close: Shutdown,
        /// How long each actor gets to finish calls, jobs and `end`.
        pub grace: Grace,
    }

    pub use crate::setup::AktorStarted;
}
#[cfg(any(aktor_shared_group, feature = "local"))]
pub use prepared::*;

pub use crate::data::{AktorData, AktorMsg};
