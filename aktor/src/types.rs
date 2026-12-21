#[cfg(any(aktor_shared_group, feature = "local"))]
pub(crate) mod group;
pub mod output;
#[cfg(any(aktor_dedicated, feature = "bevy", aktor_browser_threads))]
pub(crate) use output::AktorCleanupFailure;
pub use output::AktorJobOutput;
pub use output::AktorShutdownOutput;
pub use output::{AktorShutdownAsync, AktorShutdownSync};

#[cfg(any(aktor_shared_group, feature = "local"))]
use alloc::string::String;
use alloc::vec::Vec;
use core::convert::Infallible;
use er::*;
use pakke::{Pak, PakError, Reader, Writer};

#[cfg(any(aktor_shared_group, feature = "local"))]
use crate::report::Stored;

#[cfg(any(aktor_shared_group, feature = "local"))]
pub(crate) use internal::{ActorId, AktorGroupError};

#[cfg(any(aktor_shared_group, feature = "local"))]
mod internal {
    use super::*;
    use alloc::boxed::Box;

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

#[cfg_attr(feature = "transport", derive(pakke::Pak))]
#[derive(Clone, Copy, PartialEq, Eq, Er)]
pub enum AktorSetupError {
    InvalidCapacity(usize),
    InvalidByteBudget(usize),
    ZeroInterval,
}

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
    type Config: Pak + 'static;
    type Ready: Pak + 'static;
    type StartError: Pak + 'static;
}

#[derive(Clone, Er)]
#[non_exhaustive]
pub struct AktorShutdownError;

#[cfg(all(aktor_shared_group, not(target_family = "wasm")))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AktorProcess {
    /// Return the close report to anyone waiting and keep the process alive.
    KeepRunning,
    /// After `on_close` the process exits, so you never get past `close_now().await`.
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
    pub started_at: Vec<(ActorId, er::ErSrcLocation)>,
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

impl Pak for FailureId {
    const MEMORY: usize = 0;

    fn encode_data(&self, writer: &mut Writer) -> Result<(), PakError> {
        writer.write(&self.producer)?;
        writer.write(&self.counter.get())
    }

    fn decode_data(reader: &mut Reader<'_>) -> Result<Self, PakError> {
        let producer = reader.read()?;
        if producer == [0; 16] {
            return Err(PakError::new("zero failure id"));
        }

        core::num::NonZeroU64::new(reader.read()?)
            .map(|counter| Self { producer, counter })
            .ok_or_else(|| PakError::new("zero failure id"))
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

#[derive(Clone, Copy, PartialEq, Eq, Er)]
pub enum AktorJobError<E = Infallible> {
    Application(#[er(fmt_skip)] E),
    /// It panicked or got cut short, the report beside it says which.
    Unfinished,
}

#[cfg(any(aktor_shared_group, feature = "local"))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StopCause {
    Requested,
    #[cfg(any(aktor_dedicated, feature = "bevy", aktor_browser_local))]
    Retired(ActorId),
    Failure(FailureId),
    StartupFailure(FailureId),
}

#[derive(Clone, ErFormat)]
#[er(no_new)]
pub(crate) struct Delivery(
    pub(crate) FailureId,
    #[er(fmt_skip)] portable_atomic_util::Arc<dyn Recorded>,
);

pub(crate) trait Recorded: Send + Sync {
    fn report(&self) -> alloc::string::String;

    #[cfg(all(
        any(feature = "local", aktor_dedicated),
        not(target_has_atomic = "ptr")
    ))]
    fn snapshot(&self) -> ErSnapshot;

    #[cfg(all(any(feature = "local", aktor_dedicated), target_has_atomic = "ptr"))]
    fn branch(&self) -> ErBranch;
}
#[cfg(any(aktor_shared_group, feature = "local"))]
impl<E: core::error::Error + Send + Sync + 'static> Recorded for Stored<E> {
    fn report(&self) -> alloc::string::String {
        crate::report::text(self.er_snapshot())
    }

    #[cfg(all(
        any(feature = "local", aktor_dedicated),
        not(target_has_atomic = "ptr")
    ))]
    fn snapshot(&self) -> ErSnapshot {
        self.er_snapshot()
    }

    #[cfg(all(any(feature = "local", aktor_dedicated), target_has_atomic = "ptr"))]
    fn branch(&self) -> ErBranch {
        self.into_er_branch()
    }
}

#[cfg(any(feature = "local", aktor_dedicated))]
pub(crate) fn below<E: core::error::Error + 'static>(
    parent: impl Into<ErTree<E>>,
    failure: &dyn Recorded,
) -> ErTree<E> {
    #[cfg(target_has_atomic = "ptr")]
    return parent.into().er_add(failure.branch());
    #[cfg(not(target_has_atomic = "ptr"))]
    return parent.into().er_save("report", failure.snapshot());
}

impl Delivery {
    #[cfg(any(aktor_shared_group, feature = "local"))]
    pub(crate) fn new(id: FailureId, failure: impl Recorded + 'static) -> Self {
        let failure: alloc::boxed::Box<dyn Recorded> = alloc::boxed::Box::new(failure);
        Self(id, failure.into())
    }

    pub(crate) fn report(&self) -> alloc::string::String {
        self.1.report()
    }

    #[cfg(any(feature = "local", aktor_dedicated))]
    pub(crate) fn failure(&self) -> &dyn Recorded {
        &*self.1
    }

    #[cfg(aktor_cross_core)]
    pub(crate) fn reported(
        receipt: Option<&Self>,
    ) -> (crate::delivery::AktorDeliveryError, alloc::string::String) {
        match receipt {
            Some(receipt) => (crate::delivery::AktorDeliveryError, receipt.report()),
            None => (
                crate::delivery::AktorDeliveryError,
                crate::report::text(
                    er_new!(crate::delivery::AktorDeliveryError, "The actor is closed")
                        .er_snapshot(),
                ),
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
        #[er(fmt_skip)]
        caller: Option<&'static core::panic::Location<'static>>,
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
    LeftRunningBeforeEnd,
    EndNotStarted,
}

/// Use `Kill` to cut stuck work at the actor's grace or `Leave` to wait up to the group's hard deadline.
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
    use crate::setup::AktorMode;
    use alloc::{boxed::Box, string::String, vec::Vec};
    use core::time::Duration;

    pub(crate) use crate::setup::LaunchError;
    pub use crate::setup::{AktorKind, AktorStart, AktorStartError};

    /// `state` stays with the actor, and you get `ready` next to its handle when you start it.
    pub struct AktorReady<S, R> {
        pub state: S,
        pub ready: R,
    }

    /// For intervals alone you can use `..AktorHooks::NONE`.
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

    #[cfg(aktor_dedicated)]
    #[derive(Clone, Copy, Debug)]
    pub struct AktorGrace {
        pub duration: Duration,
        pub process: crate::AktorProcess,
    }

    pub use crate::setup::AktorMain;
}
#[cfg(any(aktor_shared_group, feature = "local"))]
pub use prepared::*;

pub type AktorMsg = alloc::borrow::Cow<'static, str>;
