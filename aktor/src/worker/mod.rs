#[cfg(aktor_browser_workers)]
pub(crate) mod browser;
#[cfg(any(aktor_remote_server, aktor_browser_workers))]
mod error;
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
#[cfg(any(aktor_remote_server, aktor_browser_workers))]
pub use error::WorkerCause;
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
use crate::frame::Payload;
#[cfg(any(aktor_remote_server, aktor_browser_workers))]
use er::*;
#[cfg(aktor_browser_workers)]
use wire::WireFailure;

pub const VERSION: u32 = 8;

#[cfg(aktor_browser_workers)]
#[derive(pakke::Pak)]
enum Incoming<P = Payload<'static>> {
    Call {
        id: u64,
        operation: std::borrow::Cow<'static, str>,
        input: P,
    },
    Shutdown {
        deadline_ns: Option<u128>,
    },
    Initialize {
        config: P,
    },
    Closing,
    GaveUp {
        id: u64,
    },
}

#[cfg(aktor_browser_workers)]
#[derive(pakke::Pak)]
struct Frame<M> {
    // Keep `message` first so the page can read an older worker's version.
    message: M,
    // The receiver must wipe the bytes.
    secret: bool,
}

#[cfg(aktor_browser_workers)]
#[derive(Clone, Copy, PartialEq, pakke::Pak)]
enum ScriptExit {
    Running,
    Aborted,
}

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
    Withdrawn {
        id: u64,
    },
}
