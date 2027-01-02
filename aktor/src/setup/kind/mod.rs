#[cfg(feature = "local")]
use crate::message::LocalFuture;
#[cfg(feature = "local")]
use alloc::rc::Rc;

mod impls;
#[doc(hidden)]
pub use crate::types::execution::AktorExecution;
#[cfg(feature = "local")]
pub(crate) use impls::spawner;

// Spell out the features so rustc can name the missing one.
#[cfg(all(feature = "tokio", not(target_family = "wasm")))]
#[derive(Clone, Copy, Debug)]
pub struct TokioThread;

#[cfg(all(feature = "tokio", not(target_family = "wasm")))]
#[derive(Clone, Debug)]
pub struct TokioTask {
    pub runtime: tokio::runtime::Handle,
}

#[cfg(all(feature = "tokio", feature = "local", not(target_family = "wasm")))]
#[derive(Debug)]
pub struct TokioLocal<'a> {
    pub executor: &'a tokio::task::LocalSet,
}

#[cfg(all(feature = "browser_local", target_family = "wasm"))]
#[derive(Clone, Copy, Debug)]
pub struct BrowserLocal;

#[cfg(feature = "local")]
pub(crate) type LocalSpawner = Rc<dyn Fn(LocalFuture<'static, ()>) -> ErResult<(), SpawnErr>>;

#[cfg(feature = "embassy")]
#[derive(Debug)]
pub struct EmbassyLocal;

#[cfg(feature = "local")]
use er::*;
#[cfg(feature = "local")]
#[derive(Er)]
pub(crate) struct SpawnErr;

#[cfg(feature = "local")]
#[derive(Debug)]
pub struct Local;

#[cfg(feature = "local")]
pub struct Custom<Serve> {
    pub serve: Serve,
}

#[cfg(all(feature = "std_thread", not(target_family = "wasm")))]
#[derive(Clone, Copy, Debug)]
pub struct StdThread;

#[cfg(feature = "bevy")]
#[derive(Debug)]
pub struct BevyTask<'a> {
    pub executor: &'a bevy_tasks::TaskPool,
}

#[cfg(feature = "bevy")]
#[derive(Debug)]
pub struct BevyLocal<'a> {
    pub executor: &'a bevy_tasks::TaskPool,
}

#[doc(hidden)]
#[cfg(aktor_browser_workers)]
#[derive(Debug)]
pub enum BrowserWebWorker {}

#[cfg(feature = "embassy_cross_core")]
#[derive(Debug)]
pub struct EmbassyCrossCore;

#[doc(hidden)]
pub trait AktorMode {
    type Each<S: 'static>: ?Sized;
    type Interval<S: 'static>: ?Sized;

    const EXECUTION: AktorExecution;
}

/// A Web Worker that can share an `Arc` with the page. Use `try_lock()` or `aktor_latest` on the page.
/// The page can't block, so `lock()` crashes the page if another thread holds the lock.
#[cfg(all(feature = "browser_threads", target_family = "wasm"))]
#[derive(Clone, Copy, Debug)]
pub struct BrowserThread;
