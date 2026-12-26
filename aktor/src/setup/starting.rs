pub mod failed;
mod impls;
pub mod needs;

pub use impls::{Abandon, aktor_main};
#[cfg(aktor_shared_group)]
pub use impls::{Told, aktor_app, aktor_empty_runner, aktor_own_runner, aktor_runner};
pub use needs::{AktorNeedList, AktorNeeds};

use super::{
    AktorMain, AktorStartError, AktorStartShape, CanFail, CannotFail, EndCallback, StartAnswer,
    StartFailure, StartedActor,
    group::{AktorSetupGroup, Launch},
};
use crate::{AktorClosed, AktorFailure};
#[cfg(aktor_shared_group)]
use crate::{AktorGroup, setup::group::SharedSend};
#[cfg(feature = "local")]
use crate::{local, message::LocalFuture};
#[cfg(aktor_shared_group)]
use alloc::boxed::Box;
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

/// For [`aktor_main`], an app with actors that stay up as long as it does.
#[cfg(aktor_shared_group)]
pub struct AktorMainSetup<Start, Started>
where
    Start: AktorStartFn<AktorMainStarting, Started>,
{
    pub start: <() as EndCallback<Start, Started>>::Function,
    /// Gets everything that breaks and that nobody else hears. It runs on a thread of aktor's, one at a time, and the
    /// close waits for it. When the app is closed it's dropped.
    #[cfg(not(target_family = "wasm"))]
    pub on_failure: Box<dyn FnMut((AktorFailure, String)) + Send>,
    /// Gets everything that breaks and that nobody else hears. It runs on the thread you make the app on, one at a
    /// time, and the close waits for it. When the app is closed it's dropped. It can hold JS objects.
    #[cfg(target_family = "wasm")]
    pub on_failure: Box<dyn FnMut((AktorFailure, String))>,
    /// It runs when everything is closed, with an `Err` when something failed.
    #[cfg(not(target_family = "wasm"))]
    pub on_close: Box<dyn FnOnce(AktorClosed) + Send>,
    /// It runs when everything is closed, with an `Err` when something failed. It can hold JS objects.
    #[cfg(target_family = "wasm")]
    pub on_close: Box<dyn FnOnce(AktorClosed)>,
    /// How long the close waits for what hangs. An actor gets this for its `end`, a thread or a task from when it's
    /// stopped, and `on_close` once more. With zero only `on_close` still has a second.
    pub grace: Duration,
    pub process: crate::AktorProcess,
}

/// For [`aktor_app`], an app that starts empty.
#[cfg(aktor_shared_group)]
pub struct AktorAppSetup {
    /// Gets everything that breaks and that nobody else hears. It runs on a thread of aktor's, one at a time, and the
    /// close waits for it. When the app is closed it's dropped.
    #[cfg(not(target_family = "wasm"))]
    pub on_failure: Box<dyn FnMut((AktorFailure, String)) + Send>,
    /// Gets everything that breaks and that nobody else hears. It runs on the thread you make the app on, one at a
    /// time, and the close waits for it. When the app is closed it's dropped. It can hold JS objects.
    #[cfg(target_family = "wasm")]
    pub on_failure: Box<dyn FnMut((AktorFailure, String))>,
    /// It runs when everything is closed, with an `Err` when something failed.
    #[cfg(not(target_family = "wasm"))]
    pub on_close: Box<dyn FnOnce(AktorClosed) + Send>,
    /// It runs when everything is closed, with an `Err` when something failed. It can hold JS objects.
    #[cfg(target_family = "wasm")]
    pub on_close: Box<dyn FnOnce(AktorClosed)>,
    /// How long the close waits for what hangs, from when it's stopped, and `on_close` gets it once more. With zero
    /// only `on_close` still has a second.
    pub grace: Duration,
    pub process: crate::AktorProcess,
}

/// For [`aktor_runner`], actors that come and go together while the app stays up.
#[cfg(aktor_shared_group)]
pub struct AktorRunnerSetup<Start, Started>
where
    Start: AktorStartFn<AktorRunnerStarting, Started>,
{
    pub start: <() as EndCallback<Start, Started>>::Function,
    pub on_close: AktorOnClose,
    pub grace: AktorGrace,
}

/// For [`aktor_empty_runner`], threads and tasks that stop together.
#[cfg(aktor_shared_group)]
pub struct AktorEmptyRunnerSetup {
    pub on_close: AktorOnClose,
    pub grace: AktorGrace,
}

/// For [`aktor_own_runner`], threads and tasks without an app.
#[cfg(aktor_shared_group)]
pub struct AktorOwnRunnerSetup {
    /// It runs when everything is closed, with an `Err` when something failed.
    #[cfg(not(target_family = "wasm"))]
    pub on_close: Box<dyn FnOnce(AktorClosed) + Send>,
    /// It runs when everything is closed, with an `Err` when something failed. It can hold JS objects.
    #[cfg(target_family = "wasm")]
    pub on_close: Box<dyn FnOnce(AktorClosed)>,
    /// How long the close waits for what hangs, from when it's stopped, and `on_close` gets it once more.
    /// `Duration::MAX` waits as long as it takes.
    pub grace: Duration,
    pub at_drop: AktorAtDrop,
}

/// Whether dropping an own runner waits until everything in it is done.
#[cfg(aktor_shared_group)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AktorAtDrop {
    /// The drop blocks its thread until everything is done and `on_close` ran, at most the grace and `on_close` once
    /// more. It doesn't wait for a `CantStop`, or for the thread it runs on. The browser has no `Wait`, use
    /// `close_now().await` there.
    ///
    /// `process::exit` drops nothing, so drop the runner yourself before that.
    #[cfg(not(target_family = "wasm"))]
    Wait,
    /// Its threads and tasks hear the stop and still have their grace. When the program ends before that they're cut.
    DontWait,
}

/// Who hears that a runner failed.
#[cfg(aktor_shared_group)]
pub enum AktorOnClose {
    /// The app's `on_failure` gets the whole report when the runner is closed. Somebody who already waits for its
    /// `close_now()` or `closed()` gets it instead.
    ToApp,
    /// Only you.
    #[cfg(not(target_family = "wasm"))]
    Tell(Box<dyn FnOnce(AktorClosed) + Send>),
    /// Only you. It can hold JS objects.
    #[cfg(target_family = "wasm")]
    Tell(Box<dyn FnOnce(AktorClosed)>),
}

/// How long a runner waits for somebody who hangs.
#[cfg(aktor_shared_group)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AktorGrace {
    LikeApp,
    Own(Duration),
}

/// For `Local`, `Custom` and Embassy. They all run in one future, so you give it a clock and spawn it.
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
    /// Hears about calls nobody can answer anymore, what fails after `on_close`, and an error that came after a quit.
    pub on_failure: fn((AktorFailure, String)),
    pub spawn: Spawn,
    pub start: <() as EndCallback<Start, (Clock, Started)>>::Function,
    pub on_close: Close,
    /// Each actor gets this long for its `end`, and so does `on_close`.
    pub grace: Duration,
}

/// What `start` gives you. Await it, if you drop it everything closes.
// The actor's own type isn't in here. With a `&'static str` in it rustc won't let you spawn your app.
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

/// Return one actor from a helper as `impl AktorDefinition<Handle>`. When it needs others
/// you add their handles, `Aktor<Db>` for one and `(Aktor<Db>, Aktor<Files>)` for two.
/// A start that can fail is an `AktorTryDefinition<Handle, OpenErr>`.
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

/// For actors that stay on their thread. For `TokioLocal` and `BevyLocal` the handle is enough, and in an app on
/// your own clock `Group` is `local::AktorGroup<YourClock>`.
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
