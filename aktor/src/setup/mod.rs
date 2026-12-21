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

        crate::AktorConfigured::<_, _, _, _, $end, _, _> {
            name,
            kind,
            start: move || async move {
                let result = start.0.$invoke($inputs).await;
                crate::AktorJobOutput::<$form>::into_job(result)
            },
            end,
            hooks: crate::AktorHooks {
                intervals: hooks.intervals,
                before_each: crate::setup::closures::EachHook::boxed(hooks.before_each),
                after_each: crate::setup::closures::EachHook::boxed(hooks.after_each),
            },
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

macro_rules! bare {
    ([$kind:ident, $($params:tt)*] $bare:ty => $full:ty, $this:ident => $configure:expr) => {
        impl<Group, $kind, $($params)*> Launch<Group> for $bare
        where
            Group: crate::setup::group::AktorSetupGroup,
            $kind: crate::setup::AktorMode,
            $full: Launch<Group>,
        {
            type Inputs = <$full as Launch<Group>>::Inputs;
            type Given = <$full as Launch<Group>>::Given;
            type Err = <$full as Launch<Group>>::Err;
            type Shape = <$full as Launch<Group>>::Shape;
            type Ready = <$full as Launch<Group>>::Ready;

            const KIND: crate::AktorExecution = <$kind as crate::setup::AktorMode>::EXECUTION;

            fn actor_name(&self) -> &str {
                &self.name
            }

            fn validate(&self) -> Result<(), crate::AktorSetupError> {
                Ok(())
            }

            fn launch(
                self,
                context: AktorStartContext<Group>,
                inputs: Self::Inputs,
            ) -> AktorLaunch<Group, Self> {
                let $this = self;
                <$full as Launch<Group>>::launch($configure, context, inputs)
            }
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
mod starting;

#[cfg(feature = "bevy")]
mod bevy;
#[cfg(feature = "embassy_cross_core")]
mod cross_core;
#[cfg(feature = "local")]
mod custom;
mod dispatch;
#[cfg(feature = "local")]
mod driven;
mod impls;
mod seal {
    pub struct Token;
}
#[cfg(aktor_shared_group)]
pub mod runner;
#[cfg(any(aktor_dedicated, aktor_browser_local))]
mod work;
#[cfg(any(aktor_dedicated, aktor_browser_local))]
pub use work::{AktorWorkNew, AktorWorkWithEnd};
#[cfg(feature = "local")]
mod intervals;
#[cfg(all(
    feature = "local",
    any(
        all(any(feature = "tokio", feature = "bevy"), not(target_family = "wasm")),
        aktor_browser_local
    )
))]
mod local;
mod role;
pub use role::AktorRole;
mod arguments;
#[cfg(all(feature = "tokio", not(target_family = "wasm")))]
mod task;
#[cfg(aktor_dedicated)]
mod thread;
#[cfg(all(
    feature = "wasm_browser_workers",
    target_family = "wasm",
    target_os = "unknown"
))]
mod worker;

#[cfg(feature = "std")]
pub(crate) use crate::panic::run_cleanup;
pub use crate::types::output::AktorAppError;
pub use crate::types::{AktorConfigured, AktorHooks, AktorInterval, AktorNew};
pub use closures::{AktorIntervalLogic, AktorIntervalShape};
#[cfg(any(
    feature = "bevy",
    all(feature = "tokio", not(target_family = "wasm")),
    all(aktor_browser_threads, target_os = "unknown")
))]
pub(crate) use impls::validation_error;
pub use initial::{
    AktorStart, AktorStartShape, CanFail, CannotFail, InitShape, OpenedInit, ReadyInit, TryInit,
};
pub use kind as AktorKind;
pub use kind::{AktorExecution, AktorMode};
#[cfg(aktor_shared_group)]
pub use starting::{
    AktorDefinition, AktorMainSetup, AktorRunnerGiven, AktorRunnerSetup, AktorRunnerStarting,
    AktorTryDefinition, aktor_runner,
};
#[cfg(feature = "local")]
pub use starting::{AktorLocalDefinition, AktorLocalMainSetup, AktorLocalTryDefinition};
pub use starting::{AktorMainGiven, AktorMainStarting, AktorNeedList, aktor_main};

#[cfg(not(feature = "std"))]
pub(crate) fn run_cleanup<F: Future>(future: F) -> F {
    future
}

pub trait EndCallback<End, Signature> {
    type Function;
}

#[cfg(all(
    feature = "wasm_browser_workers",
    target_family = "wasm",
    target_os = "unknown"
))]
pub use worker::{AktorWorkerNew, AktorWorkerNoReady, AktorWorkerOpened};

use crate::{AktorSetupError, AktorStartReason};
use alloc::{boxed::Box, string::String, vec::Vec};
use core::{future::Future, pin::Pin, time::Duration};
use er::*;
use group::{AktorLaunch, AktorSetupGroup, Launch};

#[derive(Er)]
pub enum AktorStartError<E> {
    Application(#[er(fmt_skip)] E),
    Failed,
}

pub(crate) use initial::{LaunchError, StartFailure};

#[cfg(feature = "local")]
#[derive(Er)]
enum LocalSetupErr {
    Stopped,
}

/// What your `start` returned and the app it runs in. Every clone can close the app,
/// dropping one leaves the actors running.
#[must_use]
pub struct AktorMain<
    T,
    #[cfg(aktor_shared_group)] G = crate::AktorGroup,
    #[cfg(not(aktor_shared_group))] G,
> {
    value: T,
    group: G,
}

pub struct AktorClosed<
    #[cfg(aktor_shared_group)] G: AktorSetupGroup = crate::AktorGroup,
    #[cfg(not(aktor_shared_group))] G: AktorSetupGroup,
> {
    future: Exclusive<G::Completion>,
}

// Gives `Sync` without `unsafe` since the mutex is never locked, only reached via `get_mut`.
#[cfg(feature = "std")]
struct Exclusive<F>(parking_lot::Mutex<F>);
#[cfg(not(feature = "std"))]
struct Exclusive<F>(F);

pub type AktorThreadFuture<T> = Pin<Box<dyn Future<Output = T> + Send>>;

#[cfg(all(aktor_browser_threads, target_os = "unknown"))]
mod shared;

#[cfg(any(feature = "local", feature = "bevy", aktor_dedicated))]
pub(crate) type Prepared<S, Start, Kind, End, Signature> = AktorConfigured<
    S,
    Start,
    Kind,
    End,
    Signature,
    Option<Box<<Kind as AktorMode>::Each<S>>>,
    Option<Box<<Kind as AktorMode>::Each<S>>>,
>;
