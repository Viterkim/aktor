#[cfg(all(
    feature = "wasm_browser_workers",
    target_family = "wasm",
    target_os = "unknown"
))]
pub(crate) mod browser;
mod impls;
mod registry;
mod wire;

#[cfg(all(
    feature = "wasm_browser_workers",
    target_family = "wasm",
    target_os = "unknown"
))]
pub use browser::{
    AktorLatestResults, AktorWorker, AktorWorkerLatestSender, AktorWorkerReply, AktorWorkerRequest,
};
#[cfg(all(
    feature = "wasm_browser_worker_server",
    target_family = "wasm",
    target_os = "unknown"
))]
pub use browser::{AktorServe, AktorServeError, AktorServeWithHooks, aktor_serve};
#[doc(hidden)]
pub use inventory;
pub use registry::Operations;
#[cfg(any(
    all(feature = "remote", unix, not(target_family = "wasm")),
    all(feature = "wasm_browser_worker_server", target_family = "wasm")
))]
pub use registry::Registry;
#[doc(hidden)]
pub use registry::{Exporter, Register, Registered, Registration};
pub use wire::Codec;

#[cfg(any(
    test,
    all(feature = "remote", unix, not(target_family = "wasm")),
    all(feature = "wasm_browser_workers", target_family = "wasm")
))]
use er::*;

pub const VERSION: u32 = 1;

#[derive(Debug, Clone, pakke::Pak)]
pub struct AktorWorkerOptions {
    /// Queued and running calls. `push()` and `latest()` don't count towards either limit.
    pub max_outstanding_calls: usize,
    /// Soft byte budget for admitted calls. Oversized calls use the whole budget. Waiting inputs don't count.
    pub max_outstanding_bytes: usize,
}

#[cfg(any(
    test,
    all(feature = "remote", unix, not(target_family = "wasm")),
    all(feature = "wasm_browser_workers", target_family = "wasm")
))]
mod error;
#[cfg(any(
    test,
    all(feature = "remote", unix, not(target_family = "wasm")),
    all(feature = "wasm_browser_workers", target_family = "wasm")
))]
pub use error::{WorkerCause, WorkerError};

#[cfg(all(
    feature = "wasm_browser_workers",
    target_family = "wasm",
    target_os = "unknown"
))]
use wire::WireFailure;

#[cfg(all(
    feature = "wasm_browser_workers",
    target_family = "wasm",
    target_os = "unknown"
))]
#[derive(pakke::Pak)]
enum Incoming<P = Vec<u8>> {
    Call {
        id: u64,
        operation: std::borrow::Cow<'static, str>,
        input: P,
    },
    Shutdown {
        deadline_ns: u128,
    },
    Initialize {
        options: AktorWorkerOptions,
        config: P,
    },
    Closing,
}

#[cfg(all(
    feature = "wasm_browser_workers",
    target_family = "wasm",
    target_os = "unknown"
))]
#[derive(Clone, Copy, PartialEq, pakke::Pak)]
enum ScriptExit {
    Running,
    Aborted,
}

#[cfg(all(
    feature = "wasm_browser_workers",
    target_family = "wasm",
    target_os = "unknown"
))]
#[derive(Clone, pakke::Pak)]
struct WorkerBuild {
    contract: u64,
    operations: Vec<(String, u64)>,
}
#[cfg(all(
    feature = "wasm_browser_workers",
    target_family = "wasm",
    target_os = "unknown"
))]
impl WorkerBuild {
    // The worker can have functions of its own, the page only needs the ones it can call.
    fn supports(&self, page: &Self) -> Result<(), WorkerCause> {
        if self.contract != page.contract {
            return Err(WorkerCause::build("Config, Ready or StartError"));
        }

        for operation in &page.operations {
            if self.operations.binary_search(operation).is_err() {
                return Err(WorkerCause::build(&operation.0));
            }
        }

        Ok(())
    }
}

#[cfg(all(
    feature = "wasm_browser_workers",
    target_family = "wasm",
    target_os = "unknown"
))]
#[derive(Clone, pakke::Pak)]
enum Outgoing<P = Vec<u8>> {
    Configure {
        version: u32,
        build: WorkerBuild,
    },
    Ready {
        payload: P,
    },
    SetupFailed(WireFailure),
    Started {
        id: u64,
    },
    Answer {
        id: u64,
        output: Result<P, WireFailure>,
    },
    Finished(Result<(), WireFailure>),
    SetupRetired,
    InitNotRun {
        version: u32,
        error: WireFailure,
    },
    ReadyFailed(WireFailure),
    EndReturned(WireFailure),
    Retired,
    Panic {
        report: String,
        exit: ScriptExit,
    },
    OperationFailed(WireFailure),
    TurnLost {
        id: u64,
    },
    IntervalCut,
    EndWaiting(Option<String>),
}

#[cfg(any(
    test,
    all(feature = "remote", unix, not(target_family = "wasm")),
    all(target_family = "wasm", feature = "wasm_browser_worker_server")
))]
use crate::frame::Payload;

#[cfg(any(
    test,
    all(feature = "remote", unix, not(target_family = "wasm")),
    all(target_family = "wasm", feature = "wasm_browser_worker_server")
))]
async fn run_export<E, C>(
    export: E,
    state: &mut E::State,
    bytes: Payload<'static>,
) -> ErResult<Vec<u8>, WorkerError>
where
    E: crate::dispatch::Export<C>,
    C: Codec<E::Input> + Codec<E::Output>,
{
    let input = crate::worker::wire::codec(<C as Codec<E::Input>>::decode(&bytes), || {
        WorkerError::new(WorkerCause::Codec)
    })?;

    drop(bytes);

    let output = export.run(state, input).await;

    crate::worker::wire::codec(<C as Codec<E::Output>>::encode(&output), || {
        WorkerError::new(WorkerCause::Codec)
    })
}
