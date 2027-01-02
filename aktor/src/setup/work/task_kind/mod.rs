mod impls;

use super::{Launcher, running::Running};
use crate::AktorExecution;
use crate::setup::task_setup::Async;
pub use crate::setup::task_setup::kind::*;

/// Share your runtime's threads. The future has to be `Send` because Tokio moves it between them.
/// Heavy work blocks the other tasks.
///
/// Usually `Tokio(Handle::current())`.
#[cfg(all(feature = "tokio", not(target_family = "wasm")))]
#[derive(Clone, Debug)]
pub struct Tokio(pub tokio::runtime::Handle);

/// A thread of its own with a new Tokio runtime. The future can hold an `Rc` across an await.
#[cfg(all(feature = "tokio", not(target_family = "wasm")))]
#[derive(Clone, Copy, Debug)]
pub struct TokioThread;

/// A thread of its own that uses your runtime for sockets and timers. Cheaper with dozens of threads.
#[cfg(all(feature = "tokio", not(target_family = "wasm")))]
#[derive(Clone, Debug)]
pub struct TokioThreadOn(pub tokio::runtime::Handle);

/// Share up to `workers` Web Workers in this app (try 4). Each task stays on one worker.
/// A trap kills every task on that worker.
///
/// The future can hold JS objects here, so an `Rc` across an await compiles for the browser and then
/// fails with `Tokio` on desktop.
///
/// After a panic aktor prefers other workers for new tasks and closes the affected worker once idle.
/// A failed `import()` stays failed for every task on the same worker.
#[cfg(all(feature = "browser_threads", target_family = "wasm"))]
#[derive(Clone, Copy, Debug)]
pub struct BrowserShared {
    pub workers: usize,
}

#[cfg(aktor_browser_threads)]
pub use crate::setup::task_setup::kind::Thread as BrowserThread;

/// The event loop of the page or the worker you're on, so you can keep using its JS objects.
/// `end` runs here too, or on the page if this worker crashes. Closing the page can skip `end`.
#[cfg(all(feature = "browser_local", target_family = "wasm"))]
#[derive(Clone, Copy, Debug)]
pub struct BrowserLocal;

#[diagnostic::on_unimplemented(
    message = "`{Self}` can't run a task",
    label = "expected a kind from `AktorTaskKind`",
    note = "`AktorKind` is for actors and `AktorThreadKind` for blocking threads"
)]
pub trait AktorTaskPlace<Body, R, Out, Form, Mode = Async> {
    #[doc(hidden)]
    const EXECUTION: AktorExecution;

    #[doc(hidden)]
    fn launcher(self, running: Running, body: Body) -> Launcher;
}
