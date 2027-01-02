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
                crate::AktorOutput::<$form>::into_answer(result)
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
pub use runner::{AktorInRunner, AktorRunner, AktorRunnerAnswer, AktorRunnerEnded};
#[cfg(any(aktor_works, feature = "local"))]
pub mod task_setup;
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
    AktorAppSetup, AktorAtDrop, AktorDefinition, AktorOnClose, AktorRunnerSetup, AktorStartOn,
    AktorTryDefinition, aktor_app, aktor_run, aktor_runner, aktor_start, aktor_start_all,
};
#[cfg(feature = "local")]
pub use starting::{
    AktorLocalAppSetup, AktorLocalDefinition, AktorLocalStarting, AktorLocalTryDefinition,
    aktor_local_app,
};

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

#[derive(ErFormat)]
pub enum AktorStartError<E> {
    /// Your `start` returned this error. The `String` next to it has the full report.
    Failed(#[er(fmt_skip)] E),
    /// The actor's `start` never ran. Check the report for setup errors or a missing thread or worker.
    NeverRan,
    /// The actor crashed during startup. With `aktor_local_app` also when you ignore an actor's startup error.
    Crashed,
    /// The app or runner closed during startup.
    Stopped,
}
impl<E> core::error::Error for AktorStartError<E> {
    fn source(&self) -> Option<&(dyn core::error::Error + 'static)> {
        match self {
            Self::Stopped => Some(&crate::quit::AktorStop),
            Self::Failed(_) | Self::NeverRan | Self::Crashed => None,
        }
    }
}

pub(crate) use initial::{LaunchError, StartAnswer, StartFailure};

/// The app from [`aktor_app`](crate::aktor_app). Any clone can close it. Dropping the handle doesn't close the app.
///
/// With `aktor_local_app` you also get the value your `start` returned.
#[must_use]
pub struct AktorApp<
    #[cfg(aktor_shared_group)] T = (),
    #[cfg(not(aktor_shared_group))] T,
    #[cfg(aktor_shared_group)] G: AktorSetupGroup = crate::AktorGroup,
    #[cfg(not(aktor_shared_group))] G: AktorSetupGroup,
> {
    value: T,
    pub(crate) app: G::App,
}

pub struct AktorClosing<
    #[cfg(aktor_shared_group)] G: AktorSetupGroup = crate::AktorGroup,
    #[cfg(not(aktor_shared_group))] G: AktorSetupGroup,
> {
    owner: G::App,
    future: Exclusive<G::Completion>,
    #[cfg(aktor_shared_group)]
    waiter: Option<crate::group::failures::RunnerWaiter>,
}

#[cfg(feature = "std")]
struct Exclusive<F>(parking_lot::Mutex<F>);
#[cfg(not(feature = "std"))]
struct Exclusive<F>(F);

#[cfg(aktor_shared_group)]
pub type AktorThreadFuture<T> = Pin<Box<dyn Future<Output = T> + Send>>;
