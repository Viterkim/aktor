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
    feature = "wasm_browser_worker_server",
    target_family = "wasm",
    target_os = "unknown"
))]
pub use browser::{AktorReady, AktorServe, ServeFailure, serve_setup};
#[cfg(all(
    feature = "wasm_browser_workers",
    target_family = "wasm",
    target_os = "unknown"
))]
pub use browser::{
    LatestResults, LatestSender, Worker, WorkerReply, WorkerRequest, WorkerRequestCast,
    WorkerRequestSend,
};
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

pub const VERSION: u32 = 0;

#[derive(Debug, Clone, aktor_macros::AktorData)]
pub struct Options {
    /// Ordinary calls waiting for replies, including the running call.
    pub capacity: usize,
    /// Soft byte budget for admitted calls. Oversized calls take the whole budget.
    /// Waiting inputs and latest sessions are outside it.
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
#[derive(aktor_macros::AktorData)]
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
        config: P,
    },
    Closing,
}

#[cfg(all(
    feature = "wasm_browser_workers",
    target_family = "wasm",
    target_os = "unknown"
))]
#[derive(Clone, Copy, PartialEq, aktor_macros::AktorData)]
enum ScriptExit {
    Running,
    Aborted,
}

#[cfg(all(
    feature = "wasm_browser_workers",
    target_family = "wasm",
    target_os = "unknown"
))]
#[derive(Clone, aktor_macros::AktorData)]
enum Outgoing<P = Vec<u8>> {
    Configure {
        version: u32,
        build: String,
        options: Options,
    },
    Ready {
        payload: P,
        version: u32,
        build: String,
        options: Options,
    },
    SetupFailed(WireFailure, Option<WireFailure>),
    Started {
        id: u64,
    },
    Answer {
        id: u64,
        output: Result<P, WireFailure>,
    },
    Finished(Result<(), WireFailure>, Option<WireFailure>),
    SetupRetired,
    Unconfirmed(WireFailure),
    InitNotRun {
        version: u32,
        error: WireFailure,
    },
    SetupPending(WireFailure),
    ReadyFailed(WireFailure),
    EndReturned(WireFailure, Option<WireFailure>),
    Retired,
    ReleaseFailed(WireFailure),
    Panic {
        report: String,
        exit: ScriptExit,
    },
    OperationFailed(WireFailure),
    TurnLost {
        id: u64,
    },
    IntervalCut,
}

#[cfg(any(
    test,
    all(feature = "remote", unix, not(target_family = "wasm")),
    all(target_family = "wasm", feature = "wasm_browser_worker_server")
))]
use crate::data::frame::Payload;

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
