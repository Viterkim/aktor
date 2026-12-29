#[cfg(aktor_browser_local)]
mod browser;
mod impls;
#[cfg(aktor_tokio)]
mod tokio_local;

pub use impls::launch_local;

use crate::{AktorExecution, AktorKillSwitch, OwnerOutcome};
use tokio::sync::oneshot;

struct Completion {
    name: String,
    kind: AktorExecution,
    kill: AktorKillSwitch,
    completed: Option<oneshot::Sender<OwnerOutcome>>,
}
