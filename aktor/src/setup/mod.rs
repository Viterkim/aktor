// A macro because returning `impl AsyncFnOnce` would capture `Kind`'s lifetime and break `'static`.
macro_rules! pair_start {
    ($setup:expr, $inputs:expr, $context:ident, $invoke:ident, $convert:path, $end:ty) => {{
        let crate::AktorConfigured {
            name,
            kind,
            start,
            end,
            hooks,
            capacity,
        } = $setup;

        let prerequisites = $context.wait_prerequisites();

        crate::AktorConfigured::<_, _, _, _, $end, _, _> {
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

macro_rules! actor_fields {
    (driver) => {
        fn validate(&self, _: GroupCreation) -> Result<(), InvalidMember<'_>> {
            crate::setup::impls::validate_fields(&self.name, self.capacity, &self.hooks.intervals)
        }

        fn actor_name(&self, _: GroupCreation) -> &str {
            &self.name
        }

        fn needs_tokio_group(&self, _: GroupCreation) -> bool {
            crate::setup::group::needs_tokio(&self.kind)
        }
    };
    () => {
        actor_fields!(driver);

        fn dependency(_: GroupCreation, pending: &Self::Pending) -> Self::Dependency {
            pending.clone()
        }

        fn opened(
            _: GroupCreation,
            handle: Self::Pending,
        ) -> crate::setup::group::OpenResult<Self> {
            Ok((handle, ()))
        }
    };
}

macro_rules! bare {
    ([$kind:ident, $($params:tt)*] $bare:ty => $full:ty, $this:ident => $configure:expr) => {
        impl<$kind, $($params)*> Member for $bare
        where
            $kind: crate::setup::AktorMode,
            $full: Member,
        {
            type Inputs = <$full as Member>::Inputs;
            type Dependency = <$full as Member>::Dependency;
            type Membership = <$full as Member>::Membership;
            type Group = <$full as Member>::Group;
            type Handles = <$full as Member>::Handles;
            type Pending = <$full as Member>::Pending;
            type Opened = <$full as Member>::Opened;
            type Error = <$full as Member>::Error;
        }

        impl<$kind, $($params)*> Launch for $bare
        where
            $full: Launch,
            $kind: crate::setup::AktorMode,
        {
            fn validate(&self, _: GroupCreation) -> Result<(), InvalidMember<'_>> {
                Ok(())
            }

            fn actor_name(&self, _: GroupCreation) -> &str {
                &self.name
            }

            fn needs_tokio_group(&self, _: GroupCreation) -> bool {
                crate::setup::group::needs_tokio(&self.kind)
            }

            fn dependency(token: GroupCreation, pending: &Self::Pending) -> Self::Dependency {
                <$full as Launch>::dependency(token, pending)
            }

            fn opened(
                token: GroupCreation,
                pending: Self::Pending,
            ) -> crate::setup::group::OpenResult<Self> {
                <$full as Launch>::opened(token, pending)
            }

            fn closed(token: GroupCreation, name: &str, group: &Self::Group) -> Self::Pending {
                <$full as Launch>::closed(token, name, group)
            }

            fn launch(
                self,
                context: AktorStartContext<Self::Group>,
                inputs: Self::Inputs,
            ) -> AktorLaunch<Self> {
                let $this = self;
                <$full as Launch>::launch($configure, context, inputs)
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

#[cfg(feature = "bevy")]
mod bevy;
#[cfg(feature = "embassy_cross_core")]
mod cross_core;
#[cfg(feature = "local")]
mod custom;
#[cfg(any(aktor_shared_group, feature = "local"))]
pub(crate) mod definition;
mod dispatch;
#[cfg(feature = "local")]
mod driven;
mod impls;
#[cfg(aktor_shared_group)]
mod membership;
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

pub use crate::types::{AktorConfigured, AktorHooks, AktorInterval, AktorNew, AktorSetup};
pub use closures::{AktorIntervalLogic, AktorIntervalShape};
#[cfg(aktor_shared_group)]
pub use definition::AktorDefinition;
#[cfg(any(
    feature = "bevy",
    all(feature = "tokio", not(target_family = "wasm")),
    all(
        feature = "wasm_threads",
        target_family = "wasm",
        target_os = "unknown",
        target_feature = "atomics"
    )
))]
pub(crate) use impls::validation_error;
pub use impls::{AktorMainSetup, aktor_start};
pub use initial::{AktorBranch, AktorStart, OpenedInit, ReadyInit};
pub use kind as AktorKind;
pub use kind::{AktorExecution, AktorMode};

pub trait EndCallback<End, Signature> {
    type Function;
}

#[cfg(all(
    feature = "wasm_browser_workers",
    target_family = "wasm",
    target_os = "unknown"
))]
pub use worker::AktorWorkerNew;

use crate::{AktorSetupError, AktorStartReason};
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
    type Pending;
    type Opened;
    type Error: 'static;
}

#[diagnostic::on_unimplemented(
    message = "`{Self}` cannot start as main",
    label = "expected a main actor setup or a tuple of main actor setups",
    note = "Every member must be a main actor setup. Use `aktor_run` for `AktorWorkNew`. A start can only take handles from members listed before it."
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

/// Every clone can close the app. Dropping a clone leaves the actors running.
#[must_use]
pub struct AktorStarted<
    H,
    #[cfg(aktor_shared_group)] G = crate::AktorGroup,
    #[cfg(not(aktor_shared_group))] G,
> {
    handles: H,
    group: G,
}

#[diagnostic::on_unimplemented(
    message = "`{Self}` can't go in the close report",
    label = "needs `Debug` and `Display`, or a conversion into `(YourError, String)`"
)]
pub trait AktorAppError<Form> {
    type Error;

    fn into_report(self) -> (Self::Error, String);
}

/// Await this to get the started actors. Dropping it starts shutdown.
pub type AktorStarting<S> = StartReceipt<
    <S as Member>::Handles,
    <S as Member>::Group,
    <S as Member>::Error,
    <S as Member>::Opened,
    <S as Member>::Pending,
>;

type Commit<G, P, H, O, E> = fn(&mut G, P) -> Result<(H, O), StartFailure<E>>;

enum StartStage<H, G: AktorSetupGroup, E: 'static> {
    Starting(H, G::Ready<E>),
    Rollback(StartFailure<E>, G::Completion),
    Polling,
    Done,
}

#[must_use]
pub struct StartReceipt<H, G: AktorSetupGroup, E: 'static, O = (), P = H> {
    group: G,
    stage: StartStage<P, G, E>,
    commit: Commit<G, P, H, O, E>,
}

pub struct AktorClosed<
    #[cfg(aktor_shared_group)] G: AktorSetupGroup = crate::AktorGroup,
    #[cfg(not(aktor_shared_group))] G: AktorSetupGroup,
> {
    future: Exclusive<G::Completion>,
}

// Gives `Sync` without `unsafe` since the mutex is never locked, only reached via `get_mut`.
#[cfg(feature = "std")]
struct Exclusive<F>(std::sync::Mutex<F>);
#[cfg(not(feature = "std"))]
struct Exclusive<F>(F);

pub(crate) type StartWait<Group, E> = <Group as AktorSetupGroup>::Ready<E>;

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
pub(crate) type Prepared<S, Start, Kind, End, Signature> = AktorConfigured<
    S,
    Start,
    Kind,
    End,
    Signature,
    Option<Box<<Kind as AktorMode>::Each<S>>>,
    Option<Box<<Kind as AktorMode>::Each<S>>>,
>;
