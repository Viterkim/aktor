pub mod failed;
#[cfg(aktor_shared_group)]
mod hand_over;
mod impls;
pub mod needs;

#[cfg(aktor_shared_group)]
pub use hand_over::{aktor_run, aktor_start_all};
pub use impls::StartupGuard;
#[cfg(aktor_dedicated)]
pub use impls::aktor_app_on;
#[cfg(feature = "local")]
pub use impls::aktor_local_app;
#[cfg(aktor_shared_group)]
pub use impls::{CloseHandler, aktor_app, aktor_runner, aktor_start};
#[cfg(feature = "local")]
pub use needs::AktorNeedList;
pub use needs::AktorNeeds;
#[cfg(aktor_shared_group)]
pub use needs::{AktorNoArguments, NoNeeds};

#[cfg(feature = "local")]
use super::EndCallback;
use super::{
    AktorApp, AktorStartError, AktorStartShape, CanFail, CannotFail, StartAnswer, StartFailure,
    StartedActor,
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

#[cfg(feature = "local")]
pub struct AktorLocalStarting<G> {
    group: G,
}

/// The runtime available to tasks in this app and its runners.
#[cfg(aktor_dedicated)]
#[derive(Clone, Debug, Default)]
pub enum AktorRuntime {
    #[default]
    Std,
    /// Aktor runs the tasks on its workers and enters this runtime for timers and I/O.
    #[cfg(aktor_tokio)]
    Tokio(tokio::runtime::Handle),
}

/// For [`aktor_app`].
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

/// Who a runner from [`aktor_runner`] belongs to.
#[cfg(aktor_shared_group)]
pub enum AktorRunnerSetup<'a> {
    /// Closes with the app, before the app's own actors, and shares its time limit.
    /// Dropping the runner requests a stop and returns immediately.
    InApp {
        app: &'a AktorApp,
        on_close: AktorOnClose,
    },
    /// No app. For a library or a driver thread that has to outlive the window.
    Alone {
        /// Runs after every thread, task and actor in the runner is gone or the time limit ran out.
        #[cfg(not(target_family = "wasm"))]
        on_close: Box<dyn FnOnce(AktorClosed) + Send>,
        /// The callback can hold JS objects.
        #[cfg(target_family = "wasm")]
        on_close: Box<dyn FnOnce(AktorClosed)>,
        grace: AktorLimit,
        at_drop: AktorAtDrop,
    },
}

/// Whether dropping an [`AktorRunnerSetup::Alone`] runner blocks. In the browser use `close_now().await` to wait.
#[cfg(aktor_shared_group)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AktorAtDrop {
    /// Block for the runner and `on_close`, each with its own time limit. Skips `CantStop` bodies.
    /// Dropping the runner from one of its own threads or tasks only waits for the others.
    /// On the runner's shared workers it requests a stop and returns immediately.
    /// Blocking there could keep other tasks on that worker from ever finishing.
    ///
    /// Drop the runner before calling `process::exit` because `exit` skips destructors.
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
pub struct AktorLocalAppSetup<Clock, Spawn, Start, Close, Spawned, Started, Closed = ()>
where
    Clock: local::clock::AktorGroupClock,
    Spawn: Fn(LocalFuture<'static, ()>) -> Spawned,
    Start: AktorStartFn<local::AktorStarting<Clock>, Started>,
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

/// Dropping a pending start inside `aktor_local_app` closes the local app.
// Keep the actor type out of this future. A `&'static str` in the actor would prevent spawning the app.
#[must_use = "await the actor's startup future. Dropping it closes the local app"]
pub struct AktorOneStart<'a, G: AktorSetupGroup, Ready, Given, E, Shape, T = Given> {
    ready: Option<Ready>,
    unfinished: impls::Unfinished<G>,
    wrap: fn(Given) -> T,
    app: PhantomData<&'a G>,
    shape: PhantomData<fn() -> (Shape, E)>,
}

#[cfg(feature = "local")]
#[diagnostic::on_unimplemented(
    message = "`start` must be a function",
    label = "expected an async function that starts actors using `&{App}`",
    note = "set `start: boot` and define `async fn boot(app: &{App}) -> .. {{ app.start(your_actor, ()).await }}`"
)]
pub trait AktorStartFn<App, Started>: AsyncFnOnce(&App) -> Started {}
#[cfg(feature = "local")]
#[diagnostic::do_not_recommend]
impl<F: AsyncFnOnce(&App) -> Started, App, Started> AktorStartFn<App, Started> for F {}

type StartResult<T, E> = Result<T, (AktorStartError<E>, String)>;

/// Pass `&app` or `&runner` to [`aktor_start`] to get a handle.
/// Pass `runner` by value to get the runner back with the actor inside.
#[cfg(aktor_shared_group)]
#[diagnostic::on_unimplemented(
    message = "can't start this actor on `{Self}`",
    label = "expected `&app`, `&runner` or a new empty `runner`"
)]
pub trait AktorStartOn<Given> {
    type Started;

    #[doc(hidden)]
    fn owner(&self) -> crate::AktorKillSwitch;
    #[doc(hidden)]
    fn started(self, given: Given) -> Self::Started;
}

/// Return `impl AktorDefinition<Handle>` from a helper that defines an actor.
/// For a fallible start use `AktorTryDefinition<Handle, OpenErr>`.
#[cfg(aktor_shared_group)]
#[diagnostic::on_unimplemented(
    message = "expected an infallible start returning `{Given}`",
    note = "for `Try`, return `impl AktorTryDefinition<{Given}, StartError>` instead",
    note = "for `Opened` and `TryOpened` use `(handle, ready)` in place of `{Given}`"
)]
pub trait AktorDefinition<Given>:
    Launch<
        AktorGroup,
        Given = Given,
        Err = Infallible,
        Shape = CannotFail,
        Inputs = (),
        Ready: SharedSend,
    >
{
}
#[cfg(aktor_shared_group)]
#[diagnostic::do_not_recommend]
impl<T, Given> AktorDefinition<Given> for T where
    T: Launch<
            AktorGroup,
            Given = Given,
            Err = Infallible,
            Shape = CannotFail,
            Inputs = (),
            Ready: SharedSend,
        >
{
}

#[cfg(aktor_shared_group)]
pub trait AktorTryDefinition<Given, E>:
    Launch<AktorGroup, Given = Given, Err = E, Shape = CanFail, Inputs = (), Ready: SharedSend>
{
}
#[cfg(aktor_shared_group)]
impl<T, Given, E> AktorTryDefinition<Given, E> for T where
    T: Launch<AktorGroup, Given = Given, Err = E, Shape = CanFail, Inputs = (), Ready: SharedSend>
{
}

/// Use `impl AktorLocalDefinition<Handle>` with `TokioLocal` and `BevyLocal`. For an app with its own clock use
/// `local::AktorGroup<YourClock>` for `Group`.
#[cfg(feature = "local")]
#[diagnostic::on_unimplemented(
    message = "expected an infallible start returning `{Given}`",
    note = "for `Try`, return `impl AktorLocalTryDefinition<{Given}, StartError, {Group}, {Needs}>` instead",
    note = "for `Opened` and `TryOpened` use `(handle, ready)` in place of `{Given}`"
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
    message = "`{Self}` can't start in an app",
    label = "this kind only runs in a runner"
)]
pub trait AktorMainGiven: StartedActor {}

#[cfg(aktor_shared_group)]
#[diagnostic::on_unimplemented(
    message = "`{Self}` can't start in a runner",
    label = "this kind only runs in an app"
)]
pub trait AktorRunnerGiven {
    type Safe: StartedActor;

    fn safe(self) -> Self::Safe;
}

#[derive(Debug)]
pub struct InApp;
