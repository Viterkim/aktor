mod impls;
mod needs;

pub use impls::aktor_main;
#[cfg(aktor_shared_group)]
pub use impls::aktor_runner;
pub use needs::{AktorNeedList, AktorNeeds};

use super::{
    AktorMain, AktorStartError, AktorStartShape, CanFail, CannotFail, EndCallback, StartFailure,
    group::{AktorSetupGroup, Launch},
};
use crate::AktorShutdownReport;
#[cfg(aktor_shared_group)]
use crate::{AktorGroup, setup::group::SharedSend};
#[cfg(feature = "local")]
use crate::{local, message::LocalFuture};
use alloc::string::String;
use core::{convert::Infallible, future::Future, marker::PhantomData, time::Duration};

pub struct AktorMainStarting<
    #[cfg(aktor_shared_group)] G = AktorGroup,
    #[cfg(not(aktor_shared_group))] G,
> {
    group: G,
}

#[cfg(aktor_shared_group)]
pub struct AktorRunnerStarting {
    group: AktorGroup,
}

#[cfg(aktor_shared_group)]
pub struct AktorMainSetup<Start, Close, Started, Closed = ()>
where
    Start: AktorStartFn<AktorMainStarting, Started>,
    Close: FnOnce(AktorShutdownReport) -> Closed,
{
    pub start: <() as EndCallback<Start, Started>>::Function,
    pub on_close: Close,
    /// How long each actor gets to finish calls, jobs and `end`.
    #[cfg(not(target_family = "wasm"))]
    pub grace: crate::AktorGrace,
    #[cfg(target_family = "wasm")]
    pub grace: Duration,
}

#[cfg(aktor_shared_group)]
pub struct AktorRunnerSetup<Start, Close, Started, Closed = ()>
where
    Start: AktorStartFn<AktorRunnerStarting, Started>,
    Close: FnOnce(AktorShutdownReport) -> Closed,
{
    pub start: <() as EndCallback<Start, Started>>::Function,
    pub on_close: Close,
    /// How long each actor gets to finish calls, jobs and `end`.
    pub grace: Duration,
}

/// For `Local`, `Custom` and Embassy. They all run in one future, so you give it a clock and spawn it.
/// With a closure for `start`, write `clock` above it.
#[cfg(feature = "local")]
pub struct AktorLocalMainSetup<Clock, Spawn, Start, Close, Spawned, Started, Closed = ()>
where
    Clock: local::clock::AktorGroupClock,
    Spawn: Fn(LocalFuture<'static, ()>) -> Spawned,
    Start: AktorStartFn<local::AktorMainStarting<Clock>, Started>,
    Close: FnOnce(AktorShutdownReport) -> Closed,
{
    #[cfg(aktor_host_producer)]
    pub producer: core::num::NonZeroU128,
    pub clock: Clock,
    pub spawn: Spawn,
    pub start: <() as EndCallback<Start, Started>>::Function,
    pub on_close: Close,
    /// How long each actor gets to finish calls, jobs and `end`.
    pub grace: Duration,
}

/// What `start` gives you. Await it, if you drop it everything closes.
// The actor's own type isn't in here. With a `&'static str` in it rustc won't let you spawn your app.
#[must_use = "await it, if you drop it everything closes"]
pub struct AktorOneStart<'a, G: AktorSetupGroup, Ready, Given, E, Shape, T = Given> {
    launched: Option<Result<Ready, StartFailure<E>>>,
    unfinished: impls::Unfinished<G>,
    wrap: fn(Given) -> T,
    app: PhantomData<&'a G>,
    shape: PhantomData<fn() -> Shape>,
}

#[diagnostic::on_unimplemented(
    message = "`start` takes a function",
    label = "expected a function that gets `&{App}` and starts your actors",
    note = "write `async fn boot(app: &{App}) -> ..` with `app.start(your_actor, ()).await` in it, and `start: boot`"
)]
pub trait AktorStartFn<App, Started>: AsyncFnOnce(&App) -> Started {}
#[diagnostic::do_not_recommend]
impl<F: AsyncFnOnce(&App) -> Started, App, Started> AktorStartFn<App, Started> for F {}

type StartResult<T, E> = Result<T, (AktorStartError<E>, String)>;

pub trait IntoMain<SpawnForm> {
    type Group: AktorSetupGroup;
    type Start: AktorStartFn<AktorMainStarting<Self::Group>, Self::Started>;
    type Started;
    type Close: FnOnce(AktorShutdownReport) -> Self::Closed;
    type Closed;

    #[track_caller]
    fn split(self) -> (Self::Group, Self::Start, Self::Close);
}

/// Return one actor from a helper as `impl AktorDefinition<Handle>`. When it needs others
/// you add their handles, `Aktor<Db>` for one and `(Aktor<Db>, Aktor<Files>)` for two.
/// A start that can fail is an `AktorTryDefinition<Handle, OpenErr>`.
#[cfg(aktor_shared_group)]
pub trait AktorDefinition<Given, Needs: AktorNeedList = ()>:
    Launch<
        AktorGroup,
        Given = Given,
        Err = Infallible,
        Shape = CannotFail,
        Inputs = Needs::Args,
        Ready: SharedSend,
    >
{
}
#[cfg(aktor_shared_group)]
impl<T, Given, Needs: AktorNeedList> AktorDefinition<Given, Needs> for T where
    T: Launch<
            AktorGroup,
            Given = Given,
            Err = Infallible,
            Shape = CannotFail,
            Inputs = Needs::Args,
            Ready: SharedSend,
        >
{
}

#[cfg(aktor_shared_group)]
pub trait AktorTryDefinition<Given, E, Needs: AktorNeedList = ()>:
    Launch<AktorGroup, Given = Given, Err = E, Shape = CanFail, Inputs = Needs::Args, Ready: SharedSend>
{
}
#[cfg(aktor_shared_group)]
impl<T, Given, E, Needs: AktorNeedList> AktorTryDefinition<Given, E, Needs> for T where
    T: Launch<
            AktorGroup,
            Given = Given,
            Err = E,
            Shape = CanFail,
            Inputs = Needs::Args,
            Ready: SharedSend,
        >
{
}

/// For actors that stay on their thread. `Group` is `AktorGroup` for `TokioLocal` and `BevyLocal`,
/// and `local::AktorGroup<YourClock>` for an app on your own clock.
#[cfg(feature = "local")]
pub trait AktorLocalDefinition<Given, Group: AktorSetupGroup, Needs: AktorNeedList = ()>:
    Launch<Group, Given = Given, Err = Infallible, Shape = CannotFail, Inputs = Needs::Args>
{
}
#[cfg(feature = "local")]
impl<T, Given, Group, Needs> AktorLocalDefinition<Given, Group, Needs> for T
where
    T: Launch<Group, Given = Given, Err = Infallible, Shape = CannotFail, Inputs = Needs::Args>,
    Group: AktorSetupGroup,
    Needs: AktorNeedList,
{
}

#[cfg(feature = "local")]
pub trait AktorLocalTryDefinition<Given, Group: AktorSetupGroup, E, Needs: AktorNeedList = ()>:
    Launch<Group, Given = Given, Err = E, Shape = CanFail, Inputs = Needs::Args>
{
}
#[cfg(feature = "local")]
impl<T, Given, Group, E, Needs> AktorLocalTryDefinition<Given, Group, E, Needs> for T
where
    T: Launch<Group, Given = Given, Err = E, Shape = CanFail, Inputs = Needs::Args>,
    Group: AktorSetupGroup,
    Needs: AktorNeedList,
{
}

#[diagnostic::on_unimplemented(
    message = "`{Self}` can't start on main",
    label = "this ends by itself, and main stays up",
    note = "start it in a runner with `aktor_runner`"
)]
pub trait AktorMainGiven {}

#[cfg(aktor_shared_group)]
#[diagnostic::on_unimplemented(
    message = "`{Self}` can't start in a runner",
    label = "this kind only runs on main"
)]
pub trait AktorRunnerGiven {
    type Safe;

    fn safe(self) -> Self::Safe;
}

pub struct InMain;
#[cfg(aktor_shared_group)]
pub struct InRunner;
