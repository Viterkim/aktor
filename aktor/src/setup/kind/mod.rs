//! Where the actor runs. Use AktorExecution to read the kind from a report.

#[cfg(feature = "local")]
use crate::{local::clock::AktorGroupClock, message::LocalFuture};
#[cfg(feature = "local")]
use alloc::rc::Rc;
#[cfg(feature = "local")]
use core::marker::PhantomData;

mod impls;
pub use crate::AktorExecution;
#[cfg(feature = "local")]
pub use impls::*;

#[cfg(all(feature = "tokio", not(target_family = "wasm")))]
mod tokio {
    #[derive(Clone, Copy, Debug)]
    pub struct TokioThread(pub crate::AktorStuck);

    #[derive(Clone, Debug)]
    pub struct TokioTask {
        pub stuck: crate::AktorStuck,
        pub runtime: ::tokio::runtime::Handle,
    }

    #[cfg(feature = "local")]
    pub struct TokioLocal<'a> {
        pub executor: &'a ::tokio::task::LocalSet,
    }
}
#[cfg(all(feature = "tokio", not(target_family = "wasm")))]
pub use tokio::*;

#[cfg(all(
    feature = "browser_local",
    target_family = "wasm",
    target_os = "unknown"
))]
#[derive(Clone, Copy, Debug)]
pub struct BrowserLocal;

#[cfg(feature = "local")]
pub(crate) type LocalSpawner = Rc<dyn Fn(LocalFuture<'static, ()>) -> ErResult<(), SpawnErr>>;

#[cfg(feature = "embassy")]
pub struct EmbassyLocal {
    pub(crate) spawn: LocalSpawner,
}

#[cfg(feature = "local")]
use er::*;
#[cfg(feature = "local")]
#[derive(Er)]
pub(crate) struct SpawnErr;

#[cfg(feature = "local")]
pub struct Local<Clock: AktorGroupClock> {
    pub(crate) spawn: LocalSpawner,
    pub clock: PhantomData<fn() -> Clock>,
}

#[cfg(feature = "local")]
pub struct Custom<Clock: AktorGroupClock, Runner> {
    pub(crate) spawn: LocalSpawner,
    pub runner: Runner,
    pub clock: PhantomData<fn() -> Clock>,
}

#[cfg(all(feature = "std_thread", not(target_family = "wasm")))]
#[derive(Clone, Copy, Debug)]
pub struct StdThread(pub crate::AktorStuck);

#[cfg(feature = "bevy")]
mod bevy {
    use bevy_tasks::TaskPool;

    pub struct BevyTask<'a> {
        pub stuck: crate::AktorStuck,
        pub executor: &'a TaskPool,
    }

    pub struct BevyLocal<'a> {
        pub executor: &'a TaskPool,
    }
}
#[cfg(feature = "bevy")]
pub use bevy::*;

#[cfg(all(
    feature = "wasm_browser_workers",
    target_family = "wasm",
    target_os = "unknown"
))]
pub struct BrowserWebWorker<C: crate::AktorWorkerContract> {
    pub stuck: crate::AktorStuck,
    pub program: alloc::string::String,
    state: PhantomData<fn() -> C>,
}

#[cfg(feature = "embassy_cross_core")]
pub struct EmbassyCrossCore {
    pub(crate) spawn: LocalSpawner,
}

/// The execution kind supplies the hook types and the label used in reports.
pub trait AktorMode {
    type Each<S: 'static>: ?Sized;
    type Interval<S: 'static>: ?Sized;

    const EXECUTION: AktorExecution;
    const MAX_CAPACITY: usize = usize::MAX;
}

#[cfg(all(
    feature = "wasm_threads",
    target_family = "wasm",
    target_os = "unknown",
    target_feature = "atomics"
))]
pub struct BrowserThread {
    pub stuck: crate::AktorStuck,
    pub program: alloc::string::String,
}
