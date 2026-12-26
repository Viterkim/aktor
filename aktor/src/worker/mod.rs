#[cfg(aktor_browser_workers)]
pub(crate) mod browser;
#[cfg(target_family = "wasm")]
mod exports;
#[cfg(aktor_browser_workers)]
mod impls;
mod registry;
mod wire;

#[cfg(aktor_browser_workers)]
pub use browser::{
    AktorBrowserLatestResults, AktorWebWorker, AktorWebWorkerLatestSender, AktorWebWorkerReply,
    AktorWebWorkerRequest,
};
#[cfg(aktor_worker_server)]
pub use browser::{AktorServe, AktorServeError, AktorServeWithHooks, aktor_serve};
#[cfg(target_family = "wasm")]
#[doc(hidden)]
pub use exports::register;
#[cfg(not(target_family = "wasm"))]
#[doc(hidden)]
pub use inventory;
#[cfg(any(aktor_remote_server, aktor_worker_server))]
pub use registry::AktorRegistry;
#[cfg(aktor_remote_server)]
#[doc(hidden)]
pub use registry::DispatchErr;
pub use registry::Operations;
#[doc(hidden)]
pub use registry::{Exporter, Register, Registered, Registration};
#[doc(hidden)]
pub use wire::Answer;
pub use wire::Codec;

#[cfg(any(aktor_remote_server, aktor_browser_workers))]
use er::*;

pub const VERSION: u32 = 6;

#[cfg(any(aktor_remote_server, aktor_browser_workers))]
mod error;
#[cfg(any(aktor_remote_server, aktor_browser_workers))]
pub use error::WorkerCause;

#[cfg(any(aktor_remote_server, aktor_worker_server))]
use crate::dispatch::{Described, Export};
#[cfg(any(aktor_remote_server, aktor_browser_workers))]
use crate::frame::Payload;
#[cfg(aktor_browser_workers)]
use wire::WireFailure;

#[cfg(aktor_browser_workers)]
#[derive(pakke::Pak)]
enum Incoming<P = Payload<'static>> {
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
    /// Nobody waits for this call anymore, so the worker skips it when it still waits behind an interval or a `turn`.
    GaveUp {
        id: u64,
    },
}

#[cfg(aktor_browser_workers)]
#[derive(pakke::Pak)]
struct Frame<M> {
    // Stays in front, a page finds an old worker's version by where it is.
    message: M,
    /// Whoever reads it has to wipe it.
    secret: bool,
}

#[cfg(aktor_browser_workers)]
#[derive(Clone, Copy, PartialEq, pakke::Pak)]
enum ScriptExit {
    Running,
    Aborted,
}

/// `Nothing` is a callback or a spawned task, that isn't the fault of a call that waits.
#[cfg(aktor_browser_workers)]
#[derive(Clone, Copy, Default, pakke::Pak)]
enum Polled {
    #[default]
    Nothing,
    Actor,
    Call(u64),
    Turn,
    End,
}

#[cfg(aktor_browser_workers)]
#[derive(Clone, pakke::Pak)]
struct WorkerBuild {
    contract: u64,
    operations: Vec<(String, u64)>,
}
#[cfg(aktor_browser_workers)]
impl WorkerBuild {
    // The worker can have functions of its own, the page only needs the ones it can call.
    fn supports(&self, page: &Self) -> Result<(), WorkerCause> {
        if self.contract != page.contract {
            return Err(WorkerCause::build("Config or Start"));
        }

        for operation in &page.operations {
            if self.operations.binary_search(operation).is_err() {
                let worker = self.operations.iter().map(|(call, _)| call.into());
                let different = registry::difference(&operation.0, worker, "in the worker");
                return Err(WorkerCause::build(different));
            }
        }

        Ok(())
    }
}

#[cfg(aktor_browser_workers)]
#[derive(Clone, pakke::Pak)]
enum Crash {
    Panicked(Vec<crate::report::Panicked>),
    Threw(String),
}

#[cfg(aktor_browser_workers)]
#[derive(Clone, pakke::Pak)]
enum Outgoing<P = Payload<'static>> {
    Configure {
        version: u32,
        build: WorkerBuild,
    },
    Ready {
        // With intervals or a `turn` the page can't tell a call that waits from one that runs, so we send `Started`.
        says_started: bool,
        payload: P,
    },
    SetupFailed {
        error: WireFailure,
        data: Option<P>,
    },
    Started {
        id: u64,
    },
    Answer {
        id: u64,
        output: Result<P, WireFailure>,
    },
    Finished {
        result: Result<(), WireFailure>,
        past_grace: bool,
    },
    SetupRetired,
    InitNotRun {
        version: u32,
        error: WireFailure,
    },
    ReadyFailed(WireFailure),
    EndReturned(WireFailure),
    Retired,
    Crashed {
        crash: Crash,
        exit: ScriptExit,
        polled: Polled,
    },
    OperationFailed(WireFailure),
    TurnLost {
        id: u64,
    },
    IntervalCut,
    EndWaiting(Option<String>),
    /// After a `GaveUp`, the call never ran.
    Withdrawn {
        id: u64,
    },
}

#[cfg(aktor_worker_server)]
type Encoded = pakke::same_program::Sent;
#[cfg(aktor_remote_server)]
type Encoded = Vec<u8>;

#[cfg(any(aktor_remote_server, aktor_worker_server))]
#[derive(Er)]
struct ReadInputErr;
#[cfg(any(aktor_remote_server, aktor_worker_server))]
async fn run_export<D>(
    state: &mut D::State,
    bytes: Payload<'static>,
) -> ErResult<Encoded, WorkerCause>
where
    D: Described<Export: Export<Function = D>, Codec: Codec<D::Input> + Codec<D::Output>>,
{
    #[cfg(aktor_worker_server)]
    let input = <D::Codec as Codec<D::Input>>::decode_same_program(&bytes);
    #[cfg(aktor_remote_server)]
    let input = <D::Codec as Codec<D::Input>>::decode(&bytes);
    let input = input.er(ReadInputErr::new).er(WorkerCause::codec)?;

    drop(bytes);

    let output = <D::Export as Export>::run(state, input).await;

    #[cfg(aktor_worker_server)]
    let output = <D::Codec as Codec<D::Output>>::encode_same_program(&output);
    #[cfg(aktor_remote_server)]
    let output = <D::Codec as Codec<D::Output>>::encode(&output);

    output.er(WorkerCause::codec)
}
