pub mod failed;
mod impls;
pub mod needs;

#[cfg(aktor_shared_group)]
pub use impls::{CloseHandler, aktor_app, aktor_empty_runner, aktor_own_runner, aktor_runner};
pub use impls::{StartupGuard, aktor_main};
pub use needs::{AktorNeedList, AktorNeeds};

use super::{
    AktorMain, AktorStartError, AktorStartShape, CanFail, CannotFail, EndCallback, StartAnswer,
    StartFailure, StartedActor,
    group::{AktorSetupGroup, Launch},
};
use crate::{AktorClosed, AktorFailure, AktorLimit};
#[cfg(aktor_shared_group)]
use crate::{AktorGroup, setup::group::SharedSend};
#[cfg(feature = "local")]
use crate::{local, message::LocalFuture};
#[cfg(aktor_shared_group)]
use alloc::boxed::Box;
use alloc::string::String;
use core::{convert::Infallible, future::Future, marker::PhantomData};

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

/// Start an app with main actors using [`aktor_main`].
#[cfg(aktor_shared_group)]
pub struct AktorMainSetup<Start, Started>
where
    Start: AktorStartFn<AktorMainStarting, Started>,
{
    pub start: <() as EndCallback<Start, Started>>::Function,
    /// Runs on an aktor thread, one unreported failure at a time. Shutdown waits for the callback
    /// and drops it. On timeout `on_close` can run before the callback returns.
    #[cfg(not(target_family = "wasm"))]
    pub on_failure: Box<dyn FnMut((AktorFailure, String)) + Send>,
    /// Runs on the thread that started the app, one unreported failure at a time.
    /// You can keep JS objects here. Shutdown waits for the callback and drops it.
    #[cfg(target_family = "wasm")]
    pub on_failure: Box<dyn FnMut((AktorFailure, String))>,
    #[cfg(not(target_family = "wasm"))]
    pub on_close: Box<dyn FnOnce(AktorClosed) + Send>,
    /// The callback can hold JS objects.
    #[cfg(target_family = "wasm")]
    pub on_close: Box<dyn FnOnce(AktorClosed)>,
    pub grace: AktorLimit,
    pub process: crate::AktorProcess,
}

/// For [`aktor_app`], an app that starts empty.
#[cfg(aktor_shared_group)]
pub struct AktorAppSetup {
    /// Runs on an aktor thread, one unreported failure at a time. Shutdown waits for the callback
    /// and drops it. On timeout `on_close` can run before the callback returns.
    #[cfg(not(target_family = "wasm"))]
    pub on_failure: Box<dyn FnMut((AktorFailure, String)) + Send>,
    /// Runs on the thread that started the app, one unreported failure at a time.
    /// You can keep JS objects here. Shutdown waits for the callback and drops it.
    #[cfg(target_family = "wasm")]
    pub on_failure: Box<dyn FnMut((AktorFailure, String))>,
    #[cfg(not(target_family = "wasm"))]
    pub on_close: Box<dyn FnOnce(AktorClosed) + Send>,
    /// The callback can hold JS objects.
    #[cfg(target_family = "wasm")]
    pub on_close: Box<dyn FnOnce(AktorClosed)>,
    pub grace: AktorLimit,
    pub process: crate::AktorProcess,
}

/// Actors in an [`aktor_runner`] close together and share the app's time limit.
#[cfg(aktor_shared_group)]
pub struct AktorRunnerSetup<Start, Started>
where
    Start: AktorStartFn<AktorRunnerStarting, Started>,
{
    pub start: <() as EndCallback<Start, Started>>::Function,
    pub on_close: AktorOnClose,
}

/// For [`aktor_own_runner`], threads and tasks without an app.
#[cfg(aktor_shared_group)]
pub struct AktorOwnRunnerSetup {
    #[cfg(not(target_family = "wasm"))]
    pub on_close: Box<dyn FnOnce(AktorClosed) + Send>,
    /// The callback can hold JS objects.
    #[cfg(target_family = "wasm")]
    pub on_close: Box<dyn FnOnce(AktorClosed)>,
    pub grace: AktorLimit,
    pub at_drop: AktorAtDrop,
}

/// Whether dropping a runner from [`aktor_own_runner`] blocks. In the browser use `close_now().await` to wait.
#[cfg(aktor_shared_group)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AktorAtDrop {
    /// Block for the runner and `on_close`, each with its own time limit. Skips `CantStop` bodies.
    /// Dropping the runner from one of its own threads or tasks only waits for the others.
    ///
    /// Drop the runner yourself before `process::exit`, it skips Drop.
    #[cfg(not(target_family = "wasm"))]
    Wait,
    /// Request a stop and return immediately. The grace period still applies unless the process exits first.
    DontWait,
}

#[cfg(aktor_shared_group)]
pub enum AktorOnClose {
    /// Send the whole report to the app's `on_failure` if the close failed.
    ToApp,
    /// Read the report with `closed().await` or `close_now().await`. Dropping the runner and all
    /// pending waits without reading it sends failures to `on_failure`.
    Return,
    /// Send the report to this callback instead of the app's `on_failure`.
    #[cfg(not(target_family = "wasm"))]
    Tell(Box<dyn FnOnce(AktorClosed) + Send>),
    /// Send the report to this callback instead of the app's `on_failure`. You can keep JS objects here.
    #[cfg(target_family = "wasm")]
    Tell(Box<dyn FnOnce(AktorClosed)>),
}

/// For `Local`, `Custom` and Embassy. Supply a clock and a spawner for the future that drives the app.
#[cfg(feature = "local")]
pub struct AktorLocalMainSetup<Clock, Spawn, Start, Close, Spawned, Started, Closed = ()>
where
    Clock: local::clock::AktorGroupClock,
    Spawn: Fn(LocalFuture<'static, ()>) -> Spawned,
    Start: AktorStartFn<local::AktorMainStarting<Clock>, Started>,
    Close: FnOnce(AktorClosed) -> Closed,
{
    pub failure_ids: core::num::NonZeroU128,
    pub clock: Clock,
    /// Reports calls after close and failures missing from the close report.
    pub on_failure: fn((AktorFailure, String)),
    pub spawn: Spawn,
    pub start: <() as EndCallback<Start, (Clock, Started)>>::Function,
    pub on_close: Close,
    pub grace: AktorLimit,
}

/// Dropping this before `start` finishes closes the whole app or runner.
// Keep the actor type out of this future. A `&'static str` in the actor would prevent spawning the app.
#[must_use = "await it, if you drop it everything closes"]
pub struct AktorOneStart<'a, G: AktorSetupGroup, Ready, Given, E, Shape, T = Given> {
    ready: Option<Ready>,
    unfinished: impls::Unfinished<G>,
    wrap: fn(Given) -> T,
    app: PhantomData<&'a G>,
    shape: PhantomData<fn() -> (Shape, E)>,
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
    type Close;
    type Closed;

    #[track_caller]
    fn split(self) -> (Self::Group, Self::Start, Self::Close);
}

/// Return `impl AktorDefinition<Handle>` from a helper that defines an actor. The second type argument is the
/// handle or tuple of handles it needs, like `Aktor<Db>` or `(Aktor<Db>, Aktor<Files>)`.
/// For a fallible start use `AktorTryDefinition<Handle, OpenErr>`.
#[cfg(aktor_shared_group)]
#[diagnostic::on_unimplemented(
    message = "this isn't a start of `{Given}` that can't fail",
    note = "for `Try`, return `impl AktorTryDefinition<{Given}, StartError, {Needs}>` instead",
    note = "`Opened` and `TryOpened` give `(handle, ready)`, put that tuple where `{Given}` is"
)]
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
#[diagnostic::do_not_recommend]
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

/// Use `impl AktorLocalDefinition<Handle>` with `TokioLocal` and `BevyLocal`. For an app with its own clock use
/// `local::AktorGroup<YourClock>` for `Group`.
#[cfg(feature = "local")]
#[diagnostic::on_unimplemented(
    message = "this isn't a start of `{Given}` that can't fail",
    note = "for `Try`, return `impl AktorLocalTryDefinition<{Given}, StartError, {Group}, {Needs}>` instead",
    note = "`Opened` and `TryOpened` give `(handle, ready)`, put that tuple where `{Given}` is"
)]
pub trait AktorLocalDefinition<
    Given,
    #[cfg(aktor_shared_group)] Group: AktorSetupGroup = AktorGroup,
    #[cfg(not(aktor_shared_group))] Group: AktorSetupGroup,
    Needs: AktorNeedList = (),
>:
    Launch<Group, Given = Given, Err = Infallible, Shape = CannotFail, Inputs = Needs::Args>
{
}
#[cfg(feature = "local")]
#[diagnostic::do_not_recommend]
impl<T, Given, Group, Needs> AktorLocalDefinition<Given, Group, Needs> for T
where
    T: Launch<Group, Given = Given, Err = Infallible, Shape = CannotFail, Inputs = Needs::Args>,
    Group: AktorSetupGroup,
    Needs: AktorNeedList,
{
}

#[cfg(feature = "local")]
pub trait AktorLocalTryDefinition<
    Given,
    E,
    #[cfg(aktor_shared_group)] Group: AktorSetupGroup = AktorGroup,
    #[cfg(not(aktor_shared_group))] Group: AktorSetupGroup,
    Needs: AktorNeedList = (),
>: Launch<Group, Given = Given, Err = E, Shape = CanFail, Inputs = Needs::Args>
{
}
#[cfg(feature = "local")]
impl<T, Given, E, Group, Needs> AktorLocalTryDefinition<Given, E, Group, Needs> for T
where
    T: Launch<Group, Given = Given, Err = E, Shape = CanFail, Inputs = Needs::Args>,
    Group: AktorSetupGroup,
    Needs: AktorNeedList,
{
}

#[diagnostic::on_unimplemented(
    message = "`{Self}` can't start on main",
    label = "this kind only runs in a runner"
)]
pub trait AktorMainGiven: StartedActor {}

#[cfg(aktor_shared_group)]
#[diagnostic::on_unimplemented(
    message = "`{Self}` can't start in a runner",
    label = "this kind only runs on main"
)]
pub trait AktorRunnerGiven {
    type Safe: StartedActor;

    fn safe(self) -> Self::Safe;
}

#[derive(Debug)]
pub struct InMain;
#[cfg(aktor_shared_group)]
#[derive(Debug)]
pub struct InRunner;
