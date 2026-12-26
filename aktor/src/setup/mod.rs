// A macro because returning `impl AsyncFnOnce` would capture `Kind`'s lifetime and break `'static`.
macro_rules! pair_start {
    ($setup:expr, $inputs:expr, $invoke:ident, $end:ty, $form:ty) => {{
        let crate::AktorConfigured {
            name,
            kind,
            start,
            end,
            hooks,
            capacity,
        } = $setup;

        crate::AktorConfigured::<_, _, _, _, $end> {
            name,
            kind,
            start: move || async move {
                let result = start.0.$invoke($inputs).await;
                crate::AktorJobOutput::<$form>::into_job(result)
            },
            end,
            hooks,
            capacity,
        }
    }};
}

macro_rules! actor_fields {
    ($kind:ty) => {
        const KIND: AktorExecution = <$kind as crate::setup::AktorMode>::EXECUTION;

        fn actor_name(&self) -> &str {
            &self.name
        }

        fn validate(&self) -> Result<(), AktorSetupError> {
            crate::setup::impls::validate_fields(self.capacity, &self.hooks.intervals)
        }
    };
}

use crate::start_context::{AktorStartContext, GroupCreation, StartScope};

pub mod closures;
pub(crate) mod group;
mod initial;
pub mod kind;
#[cfg(feature = "local")]
pub(crate) mod ready;
mod shutdown;
pub(crate) mod starting;

#[cfg(feature = "bevy")]
mod bevy;
#[cfg(feature = "local")]
mod custom;
mod dispatch;
#[cfg(feature = "local")]
mod driven;
mod impls;
mod seal {
    #[derive(Debug)]
    pub struct Token;
}
#[cfg(aktor_shared_group)]
pub mod runner;
#[cfg(aktor_browser)]
pub use runner::AktorBrowserLatestResults;
#[cfg(aktor_threads)]
pub use runner::AktorRunnerOf;
#[cfg(aktor_shared_group)]
pub use runner::{AktorApp, AktorInRunner, AktorRunner, AktorRunnerAnswer, AktorRunnerEnded};
#[cfg(aktor_works)]
pub mod work;
#[cfg(aktor_works)]
pub use work::*;
#[cfg(feature = "local")]
mod intervals;
#[cfg(all(feature = "local", any(aktor_task, aktor_browser_local)))]
mod local;
mod role;
pub use role::AktorRole;
pub mod arguments;
#[cfg(aktor_tokio)]
mod task;
#[cfg(aktor_threads)]
mod thread;
#[cfg(aktor_browser_workers)]
mod worker;

#[cfg(feature = "std")]
pub(crate) use crate::panic::{drop_error, run_cleanup};
pub use crate::types::output::AktorUserError;
pub use crate::types::{AktorConfigured, AktorHooks, AktorInterval, AktorNew};
pub use closures::{AktorIntervalLogic, AktorIntervalShape};
pub use initial::{AktorStart, AktorStartShape, CanFail, CannotFail, InitShape, StartedActor};
pub use kind as AktorKind;
pub use kind::{AktorExecution, AktorMode};
#[cfg(aktor_shared_group)]
pub use starting::{
    AktorAppSetup, AktorAtDrop, AktorDefinition, AktorEmptyRunnerSetup, AktorGrace, AktorMainSetup,
    AktorOnClose, AktorOwnRunnerSetup, AktorRunnerSetup, AktorRunnerStarting, AktorTryDefinition,
    aktor_app, aktor_empty_runner, aktor_own_runner, aktor_runner,
};
#[cfg(feature = "local")]
pub use starting::{AktorLocalDefinition, AktorLocalMainSetup, AktorLocalTryDefinition};
pub use starting::{AktorMainStarting, aktor_main};

#[cfg(not(feature = "std"))]
pub(crate) fn run_cleanup<F: Future>(future: F) -> F {
    future
}

#[cfg(not(feature = "std"))]
pub(crate) fn drop_error<T>(value: T) -> Result<(), Vec<crate::report::Panicked>> {
    drop(value);
    Ok(())
}

pub trait EndCallback<End, Signature> {
    type Function;
}

#[cfg(aktor_browser_workers)]
pub use worker::AktorWebWorkerNew;

use crate::{AktorSetupError, AktorStartReason};
use alloc::{boxed::Box, string::String, vec::Vec};
use core::{future::Future, pin::Pin, time::Duration};
use er::*;
use group::{AktorLaunch, AktorSetupGroup, Launch};

#[derive(Er)]
pub enum AktorStartError<E> {
    /// What your `start` returned. The `String` next to it has the whole report.
    Failed(#[er(fmt_skip)] E),
    /// An actor's own `start` never ran, or yours didn't. There was no thread or worker, or a setup is wrong, the
    /// report says which.
    NeverRan,
    /// Something crashed before everything was up, also when your `start` went on after an actor's `start` failed.
    Crashed,
    /// Somebody closed it before everything was up. For a runner that can also be its app, whatever the reason.
    Stopped,
}

pub(crate) use initial::{LaunchError, StartAnswer, StartFailure};

/// What your `start` returned and the app it runs in. Every clone can close the app, and dropping one leaves the actors
/// running.
#[must_use]
pub struct AktorMain<
    #[cfg(aktor_shared_group)] T = (),
    #[cfg(not(aktor_shared_group))] T,
    #[cfg(aktor_shared_group)] G: AktorSetupGroup = crate::AktorGroup,
    #[cfg(not(aktor_shared_group))] G: AktorSetupGroup,
> {
    value: T,
    app: G::App,
}

pub struct AktorClosing<
    #[cfg(aktor_shared_group)] G: AktorSetupGroup = crate::AktorGroup,
    #[cfg(not(aktor_shared_group))] G: AktorSetupGroup,
> {
    future: Exclusive<G::Completion>,
    #[cfg(aktor_shared_group)]
    asks: Option<crate::group::telling::Asks>,
}

// Only here for `Sync` without `unsafe`. The mutex is never locked, we always have it as `&mut`.
#[cfg(feature = "std")]
struct Exclusive<F>(parking_lot::Mutex<F>);
#[cfg(not(feature = "std"))]
struct Exclusive<F>(F);

#[cfg(aktor_shared_group)]
pub type AktorThreadFuture<T> = Pin<Box<dyn Future<Output = T> + Send>>;
