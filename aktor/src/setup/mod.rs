// Convert the initializer error once for launch. A macro, because a method returning
// `impl AsyncFnOnce` would also capture `Kind`, and a kind with a lifetime then isn't `'static`.
macro_rules! pair_start {
    ($setup:expr, $inputs:expr, $context:ident, $invoke:ident, $convert:path, $end:ty) => {{
        let crate::AktorNew {
            name,
            kind,
            start,
            end,
            hooks,
            capacity,
        } = $setup;

        let prerequisites = $context.wait_prerequisites();

        crate::AktorNew::<_, _, _, _, $end, _, _> {
            name,
            kind,
            start: $convert(move || async move {
                prerequisites.await;
                start.0.$invoke($inputs).await
            }),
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

use crate::start_context::{AktorStartContext, GroupCreation, StartScope};

pub mod closures;
pub(crate) mod group;
mod initial;
pub mod kind;
#[cfg(feature = "local")]
pub(crate) mod ready;
mod shutdown;

#[cfg(feature = "bevy")]
mod bevy;
#[cfg(feature = "embassy_cross_core")]
mod cross_core;
#[cfg(feature = "local")]
mod custom;
#[cfg(any(
    feature = "local",
    all(
        any(feature = "tokio", feature = "std_thread"),
        not(target_family = "wasm")
    ),
    all(
        any(feature = "browser_local", feature = "wasm_browser_workers"),
        target_family = "wasm",
        target_os = "unknown"
    )
))]
pub(crate) mod definition;
mod dispatch;
#[cfg(feature = "local")]
mod driven;
mod impls;
#[cfg(any(
    all(
        any(feature = "tokio", feature = "std_thread"),
        not(target_family = "wasm")
    ),
    all(
        feature = "wasm_browser_workers",
        target_family = "wasm",
        target_os = "unknown"
    )
))]
mod membership;
#[cfg(any(
    all(
        any(feature = "tokio", feature = "std_thread"),
        not(target_family = "wasm")
    ),
    all(
        feature = "wasm_browser_workers",
        target_family = "wasm",
        target_os = "unknown"
    )
))]
pub mod runner;
#[cfg(all(
    any(feature = "tokio", feature = "std_thread"),
    not(target_family = "wasm")
))]
mod work;
#[cfg(all(
    any(feature = "tokio", feature = "std_thread"),
    not(target_family = "wasm")
))]
pub use work::AktorWork;
#[cfg(feature = "local")]
mod intervals;
#[cfg(all(
    feature = "local",
    any(
        all(any(feature = "tokio", feature = "bevy"), not(target_family = "wasm")),
        all(
            feature = "browser_local",
            target_family = "wasm",
            target_os = "unknown"
        )
    )
))]
mod local;
pub(crate) mod receipt;
mod role;
pub use role::AktorRole;
mod arguments;
#[cfg(all(feature = "tokio", not(target_family = "wasm")))]
mod task;
#[cfg(all(
    any(feature = "tokio", feature = "std_thread"),
    not(target_family = "wasm")
))]
mod thread;
mod tuple;
#[cfg(all(
    feature = "wasm_browser_workers",
    target_family = "wasm",
    target_os = "unknown"
))]
mod worker;

pub use crate::types::{AktorHooks, AktorInterval, AktorNew, AktorSetup};
pub use closures::AktorIntervalLogic;
#[cfg(any(
    all(
        any(feature = "tokio", feature = "std_thread"),
        not(target_family = "wasm")
    ),
    all(
        any(feature = "browser_local", feature = "wasm_browser_workers"),
        target_family = "wasm",
        target_os = "unknown"
    )
))]
pub use definition::AktorDefinition;
#[cfg(any(feature = "local", all(feature = "tokio", not(target_family = "wasm"))))]
pub(crate) use impls::validation_error;
pub use impls::{AktorMainSetup, AktorStarted, AktorStarting, aktor_start};
pub use initial::{AktorBranch, AktorStart, ReadyInit};
/// Choose where the actor runs.
pub use kind as AktorKind;
pub use kind::{AktorExecution, AktorMode};
#[cfg(all(
    feature = "wasm_browser_workers",
    target_family = "wasm",
    target_os = "unknown"
))]
pub use worker::AktorWorkerNew;

use crate::{AktorGroupError, AktorSetupError, AktorStartReason};
use alloc::{boxed::Box, string::String, vec::Vec};
use core::{future::Future, pin::Pin, time::Duration};
use er::*;
use group::{AktorLaunch, AktorSetupGroup, Launch};

/// Returned when `aktor_start` or `aktor_run` fails before the actors are ready.
#[derive(Er)]
pub enum AktorStartError<E> {
    Initializer {
        #[er(fmt_skip)]
        error: E,
    },
    Failed,
}

pub(crate) use initial::{LaunchError, StartFailure};

#[derive(Debug)]
pub struct InvalidMember<'a> {
    pub name: &'a str,
    pub kind: AktorExecution,
    pub error: AktorSetupError,
}

/// Use an [`AktorNew`], a browser worker or a tuple of them in `actors`.
#[diagnostic::on_unimplemented(
    message = "`{Self}` cannot be used in `actors`",
    label = "expected an actor setup or a tuple of actor setups"
)]
pub trait Member: Sized {
    type Inputs;
    type Dependency;
    type Membership;
    type Group: AktorSetupGroup;
    type Handles;
    /// Handle and opened value held until initialization finishes.
    type Pending;
    type Opened;
    type Error: 'static;
}

/// A main actor setup or a tuple whose members supply each other's handles.
/// Tag one with [`AktorRole`] if two earlier members share a handle type.
#[diagnostic::on_unimplemented(
    message = "`{Self}` cannot start as main",
    label = "expected a main actor setup or a tuple of main actor setups",
    note = "Every member must be a main actor setup. Use `aktor_run` for `AktorWork`. A start can only take handles from members listed before it."
)]
pub trait AktorActors<Path>: Member<Inputs = (), Membership: MainMembers> + Launch<Path> {}
#[diagnostic::do_not_recommend]
impl<T, Path> AktorActors<Path> for T where
    T: Member<Inputs = (), Membership: MainMembers> + Launch<Path>
{
}

#[cfg(feature = "local")]
#[derive(Er)]
enum LocalSetupErr {
    Stopped,
}

/// The owned future returned by an app or runner waiting for shutdown.
pub struct AktorClosed<
    #[cfg(any(
        aktor_dedicated,
        all(
            target_family = "wasm",
            any(feature = "browser_local", feature = "wasm_browser_workers")
        )
    ))] G: AktorSetupGroup = crate::AktorGroup,
    #[cfg(not(any(
        aktor_dedicated,
        all(
            target_family = "wasm",
            any(feature = "browser_local", feature = "wasm_browser_workers")
        )
    )))] G: AktorSetupGroup,
> {
    future: G::Completion,
}

pub(crate) type AktorReady<Group, E> = <Group as AktorSetupGroup>::Ready<E>;

pub struct AktorGroupMember;

pub trait MainMembers {}
impl MainMembers for AktorGroupMember {}

pub type AktorThreadFuture<T> = Pin<Box<dyn Future<Output = T> + Send>>;

#[cfg(all(
    feature = "wasm_threads",
    target_family = "wasm",
    target_os = "unknown",
    target_feature = "atomics"
))]
mod shared;

#[cfg(any(
    feature = "local",
    feature = "bevy",
    all(
        any(feature = "tokio", feature = "std_thread"),
        not(target_family = "wasm")
    )
))]
pub(crate) type Prepared<S, Start, Kind, End, Signature> = AktorNew<
    S,
    Start,
    Kind,
    End,
    Signature,
    Option<Box<<Kind as AktorMode>::Each<S>>>,
    Option<Box<<Kind as AktorMode>::Each<S>>>,
>;
