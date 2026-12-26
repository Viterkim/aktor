#[cfg(feature = "local")]
use crate::message::LocalFuture;
#[cfg(feature = "local")]
use alloc::rc::Rc;

mod impls;
#[doc(hidden)]
pub use crate::types::execution::AktorExecution;
#[cfg(feature = "local")]
pub(crate) use impls::spawner;

// The features are written out in here, so rustc can say which one is missing.
#[cfg(all(feature = "tokio", not(target_family = "wasm")))]
#[derive(Clone, Copy, Debug)]
pub struct TokioThread {
    pub stuck: crate::AktorStuck,
}

#[cfg(all(feature = "tokio", not(target_family = "wasm")))]
#[derive(Clone, Debug)]
pub struct TokioTask {
    pub stuck: crate::AktorStuck,
    pub runtime: tokio::runtime::Handle,
}

#[cfg(all(feature = "tokio", feature = "local", not(target_family = "wasm")))]
#[derive(Debug)]
pub struct TokioLocal<'a> {
    pub stuck: crate::AktorStuck,
    pub executor: &'a tokio::task::LocalSet,
}

#[cfg(all(feature = "browser_local", target_family = "wasm"))]
#[derive(Clone, Copy, Debug)]
pub struct BrowserLocal {
    pub stuck: crate::AktorStuck,
}

#[cfg(feature = "local")]
pub(crate) type LocalSpawner = Rc<dyn Fn(LocalFuture<'static, ()>) -> ErResult<(), SpawnErr>>;

#[cfg(feature = "embassy")]
#[derive(Debug)]
pub struct EmbassyLocal {
    pub stuck: crate::AktorStuck,
}

#[cfg(feature = "local")]
use er::*;
#[cfg(feature = "local")]
#[derive(Er)]
pub(crate) struct SpawnErr;

#[cfg(feature = "local")]
#[derive(Debug)]
pub struct Local {
    pub stuck: crate::AktorStuck,
}

#[cfg(feature = "local")]
pub struct Custom<Serve> {
    pub stuck: crate::AktorStuck,
    pub serve: Serve,
}

#[cfg(all(feature = "std_thread", not(target_family = "wasm")))]
#[derive(Clone, Copy, Debug)]
pub struct StdThread {
    pub stuck: crate::AktorStuck,
}

#[cfg(feature = "bevy")]
#[derive(Debug)]
pub struct BevyTask<'a> {
    pub stuck: crate::AktorStuck,
    pub executor: &'a bevy_tasks::TaskPool,
}

#[cfg(feature = "bevy")]
#[derive(Debug)]
pub struct BevyLocal<'a> {
    pub stuck: crate::AktorStuck,
    pub executor: &'a bevy_tasks::TaskPool,
}

#[doc(hidden)]
#[cfg(aktor_browser_workers)]
#[derive(Debug)]
pub enum BrowserWebWorker {}

#[cfg(feature = "embassy_cross_core")]
#[derive(Debug)]
pub struct EmbassyCrossCore {
    pub stuck: crate::AktorStuck,
}

#[doc(hidden)]
pub trait AktorMode {
    type Each<S: 'static>: ?Sized;
    type Interval<S: 'static>: ?Sized;

    const EXECUTION: AktorExecution;
}

/// A Web Worker that shares its memory with the page, so you can give it an `Arc`. The page isn't allowed to wait for a
/// lock, `lock()` crashes it when a thread has it in that moment. Use `try_lock()` there or a slot.
#[cfg(all(feature = "browser_threads", target_family = "wasm"))]
#[derive(Clone, Copy, Debug)]
pub struct BrowserThread {
    pub stuck: crate::AktorStuck,
}
