use super::{
    failed::{Panicked, Rollback, StartExit},
    *,
};
#[cfg(feature = "std")]
use crate::panic::poll_caught;
use crate::{
    AktorFailureInput, AktorFailureSource, AktorOutput, AktorPhase, AktorStartReason,
    message::consumed,
    setup::{GroupCreation, group::AktorLaunch, shutdown::AktorShutdown},
    start_context::{AktorStartContext, StartPoll},
};
#[cfg(aktor_shared_group)]
use crate::{
    AktorKillSwitch, CloseRecord, group::StartCaller, setup::runner::AktorRunner,
    start_context::StartScope,
};
#[cfg(feature = "local")]
use crate::{local::clock::AktorGroupClock, setup::kind::spawner};
use alloc::boxed::Box;
use core::{
    marker::PhantomData,
    panic::Location,
    pin::Pin,
    task::{Context, Poll, ready},
};
use er::*;

/// Start the app everything else belongs to. This is synchronous, starts no threads and can't fail.
/// Dropping the app doesn't close it.
#[cfg(aktor_shared_group)]
#[track_caller]
pub fn aktor_app(setup: AktorAppSetup) -> AktorApp {
    let AktorAppSetup {
        on_failure,
        on_close,
        grace,
        process,
    } = setup;
    let mut group = AktorGroup::new_group(grace, process);
    group.killswitch().set_on_failure(Some(on_failure));

    let mut guard = begin(&mut group, close_handler(on_close));
    open_empty(&mut group);
    guard.0 = None;

    AktorApp {
        value: (),
        app: group.into_app(),
    }
}

/// Like [`aktor_app`], with a runtime for the app's tasks. [`aktor_app`] uses [`AktorRuntime::Std`].
#[cfg(aktor_dedicated)]
#[track_caller]
pub fn aktor_app_on(runtime: AktorRuntime, setup: AktorAppSetup) -> AktorApp {
    let app = aktor_app(setup);
    app.app.set_task_runtime(runtime);
    app
}

/// Group threads, tasks and actors you want to stop together. This is synchronous, starts no threads and can't fail.
/// Dropping the runner closes it. A closed app gives you a closed runner.
///
/// Pass `&runner` to `aktor_thread`, `aktor_task` and [`aktor_start`].
/// For one actor pass the runner itself to `aktor_start` and keep the runner it returns.
#[cfg(aktor_shared_group)]
#[track_caller]
pub fn aktor_runner(setup: AktorRunnerSetup<'_>) -> AktorRunner {
    let (mut group, app, on_close, at_drop) = match setup {
        AktorRunnerSetup::InApp { app, on_close } => {
            let group = AktorGroup::new_runner(app.app.limit());
            let on_close = on_close.into_handler(&group);

            (group, Some(&app.app), on_close, AktorAtDrop::DontWait)
        }
        AktorRunnerSetup::Alone {
            on_close,
            grace,
            at_drop,
        } => {
            let group = AktorGroup::new_runner(grace);
            group.killswitch().set_on_failure(None);

            (group, None, close_handler(on_close), at_drop)
        }
    };

    let mut guard = begin(&mut group, on_close);
    if let Some(app) = app {
        GroupCreation::attach_runner(&group, app);
    }
    open_empty(&mut group);
    guard.0 = None;

    AktorRunner::new(group.killswitch(), (), at_drop)
}

/// Start an actor in `&app` or `&runner`, or pass a new `runner` by value to get both back as one value.
///
/// Calls to an actor in the app return what the function returned. In a runner they can also return
/// [`AktorRunnerEnded`](crate::AktorRunnerEnded).
///
/// Startup begins when you call `aktor_start`. On failure it waits for cleanup and returns the error.
/// Dropping the future requests cleanup and sends any failure to the app's `on_failure`.
/// A borrowed app or runner stays open. A runner you moved in drops with the future on cancellation or error.
///
/// After startup a crash closes the owner. Actors close in reverse order of the `aktor_start` calls.
#[cfg(aktor_shared_group)]
#[track_caller]
#[must_use = "dropping this future cancels the actor's startup"]
pub fn aktor_start<On, A>(
    on: On,
    actor: A,
) -> impl Future<Output = StartResult<On::Started, A::Err>> + use<On, A>
where
    On: AktorStartOn<A::Given>,
    A: Launch<AktorGroup, Inputs: AktorNoArguments, Given: StartedActor>,
{
    let caller = Location::caller();
    let owner = on.owner();
    let mut group = AktorGroup::new_group(owner.limit(), crate::AktorProcess::KeepRunning);
    let guard = begin(&mut group, CloseHandler::ToApp);
    let waiting = StartCaller::new(group.killswitch());
    GroupCreation::attach_actor(&group, &owner);

    // Start here and not in the first poll. Closing follows the order of these calls, also in a `join!`.
    let actor = start_one::<_, _, InApp, _>(&group, actor, NoNeeds, core::convert::identity);
    let running = prepare(guard, actor);

    async move {
        let started = run(group, running, Some(caller)).await;
        waiting.answered();

        let (_, given) = started?;
        Ok(on.started(given))
    }
}

#[cfg(aktor_shared_group)]
impl<H: AktorMainGiven> AktorStartOn<H> for &AktorApp {
    type Started = H;

    fn owner(&self) -> AktorKillSwitch {
        self.app.clone()
    }

    fn started(self, given: H) -> H {
        given
    }
}
#[cfg(aktor_shared_group)]
impl<T, H: AktorRunnerGiven> AktorStartOn<H> for &AktorRunner<T> {
    type Started = H::Safe;

    fn owner(&self) -> AktorKillSwitch {
        self.kill().clone()
    }

    fn started(self, given: H) -> H::Safe {
        given.safe()
    }
}
#[cfg(aktor_shared_group)]
impl<H: AktorRunnerGiven> AktorStartOn<H> for AktorRunner {
    type Started = AktorRunner<H::Safe>;

    fn owner(&self) -> AktorKillSwitch {
        self.kill().clone()
    }

    fn started(self, given: H) -> Self::Started {
        self.with_value(given.safe())
    }
}

/// Start an app on an executor you drive yourself, like Embassy or your own event loop.
/// Dropping this future during startup closes the app.
#[cfg(feature = "local")]
#[track_caller]
pub fn aktor_local_app<
    Clock,
    Spawn,
    Start,
    Close,
    Spawned,
    Started,
    Closed,
    Form,
    Mode,
    SpawnForm,
>(
    setup: AktorLocalAppSetup<Clock, Spawn, Start, Close, Spawned, Started, Closed>,
) -> impl Future<Output = StartResult<AktorApp<Started::Value, local::AktorGroup<Clock>>, Started::Err>>
where
    Clock: AktorGroupClock,
    Spawn: Fn(LocalFuture<'static, ()>) -> Spawned + 'static,
    Spawned: AktorOutput<SpawnForm, Value = ()>,
    Start: AktorStartFn<local::AktorStarting<Clock>, Started>,
    Close: FnOnce(AktorClosed) -> Closed + 'static,
    Started: AktorOutput<Form>,
    local::AktorGroup<Clock>: AktorShutdown<Close, Closed, Mode>,
{
    let mut group = local::AktorGroup::<Clock>::spawned_by(
        setup.grace,
        setup.on_failure,
        spawner(setup.spawn),
        setup.failure_ids,
    );
    let (start, on_close) = (setup.start, setup.on_close);

    async move {
        let guard = begin(&mut group, on_close);
        let app = AktorLocalStarting {
            group: group.registration(),
        };

        let running = prepare(guard, async move { start(&app).await });
        let (group, value) = run(group, running, None).await?;
        Ok(AktorApp {
            value,
            app: group.into_app(),
        })
    }
}

#[cfg(aktor_shared_group)]
fn open_empty(group: &mut AktorGroup) {
    if !group.commit_start() {
        group.close_unopened();
    }
}

#[cfg(aktor_shared_group)]
pub enum CloseHandler {
    #[cfg(not(target_family = "wasm"))]
    Callback(Box<dyn FnOnce(CloseRecord) + Send>),
    #[cfg(target_family = "wasm")]
    Callback(Box<dyn FnOnce(CloseRecord)>),
    ToApp,
}

#[cfg(aktor_shared_group)]
fn close_handler(on_close: impl FnOnce(AktorClosed) + SharedSend + 'static) -> CloseHandler {
    CloseHandler::Callback(Box::new(move |report| on_close(report.into_closed())))
}

#[cfg(aktor_shared_group)]
impl AktorOnClose {
    fn into_handler(self, group: &AktorGroup) -> CloseHandler {
        match self {
            Self::Tell(on_close) => close_handler(on_close),
            Self::ToApp => CloseHandler::ToApp,
            Self::Return => {
                group.killswitch().reserve_runner_report();
                CloseHandler::ToApp
            }
        }
    }
}

fn begin<G, Close, Closed, Mode>(group: &mut G, on_close: Close) -> StartupGuard<G>
where
    G: AktorSetupGroup + AktorShutdown<Close, Closed, Mode>,
{
    let guard = StartupGuard(Some(group.registration()));
    group.begin_start(GroupCreation);
    let result = AktorShutdown::on_shutdown(group, on_close)
        .er_with(|error| error.start_reason())
        .and_then(|()| group.start_driver());
    let Err(error) = result else {
        return guard;
    };

    let kill = group.killswitch(GroupCreation);
    if G::startup_id(&kill).is_none() {
        let failure = AktorFailureSource::GroupDriver.er_add(error);
        G::fail_startup(&kill, AktorFailureInput::from_tree(failure));
    }
    guard
}

pub struct StartupGuard<G: AktorSetupGroup>(pub Option<G>);
impl<G: AktorSetupGroup> Drop for StartupGuard<G> {
    fn drop(&mut self) {
        if let Some(group) = &self.0 {
            group.abandon_start(GroupCreation);
            G::stop(&group.killswitch(GroupCreation));
        }
    }
}

struct Running<G: AktorSetupGroup, F> {
    guard: StartupGuard<G>,
    function: Option<Pin<Box<F>>>,
}
impl<G: AktorSetupGroup, F> Drop for Running<G, F> {
    fn drop(&mut self) {
        if let (Some(group), Some(function)) = (&self.guard.0, self.function.take()) {
            let kill = group.killswitch(GroupCreation);
            G::set_start_poll(&kill, StartPoll::Running);
            G::stop(&kill);
            discard(group, function);
            G::set_start_poll(&kill, StartPoll::Gone);
        }
    }
}

type Answer<T, E> = Result<T, (E, String)>;

fn prepare<G: AktorSetupGroup, Started: AktorOutput<Form>, Form>(
    guard: StartupGuard<G>,
    function: impl Future<Output = Started>,
) -> Running<G, impl Future<Output = Answer<Started::Value, Started::Err>>> {
    Running {
        guard,
        function: Some(Box::pin(async move { function.await.into_answer() })),
    }
}

async fn run<G: AktorSetupGroup, T, E>(
    mut group: G,
    mut running: Running<G, impl Future<Output = Answer<T, E>>>,
    caller: Option<&'static Location<'static>>,
) -> StartResult<(G, T), E> {
    let kill = group.killswitch(GroupCreation);
    let ran = caller.is_some() || !G::is_stopping(&kill);

    let result = match &mut running.function {
        Some(function) if ran => poll_start(&group, function.as_mut()).await,
        Some(_) | None => None,
    };
    G::set_start_poll(&kill, StartPoll::Running);
    discard(&group, running.function.take());

    // On cancellation `error` has to drop before `closing` lets `on_close` run.
    let mut closing = None;
    let mut error = None;
    let exit = match result {
        None => StartExit::Interrupted { ran },
        #[cfg(feature = "std")]
        Some(Err(payload)) => StartExit::Panicked(payload),
        #[cfg(not(feature = "std"))]
        Some(Err(never)) => match never {},
        Some(Ok(Err((own, text)))) => {
            error = Some(own);
            StartExit::Error(core::any::type_name::<E>(), text)
        }
        Some(Ok(Ok(value))) if group.commit_start() => {
            G::set_start_poll(&kill, StartPoll::Gone);
            running.guard.0 = None;
            return Ok((group, value));
        }
        Some(Ok(Ok(value))) => {
            discard(&group, value);
            StartExit::Interrupted { ran }
        }
    };

    let guard = StartupGuard(running.guard.0.take());
    let (reason, text) = match closing.insert(group.rollback(guard, exit, caller)).await {
        Rollback::Failed(reason, text) => (reason, text),
        #[cfg(feature = "std")]
        Rollback::Panicked(payload) => crate::panic::resume(payload),
    };
    let reason = match reason {
        AktorStartError::Failed(()) => AktorStartError::Failed(error.unwrap_or_else(|| consumed())),
        AktorStartError::NeverRan => AktorStartError::NeverRan,
        AktorStartError::Crashed => AktorStartError::Crashed,
        AktorStartError::Stopped => AktorStartError::Stopped,
    };
    Err((reason, text))
}

#[cfg(feature = "std")]
fn discard<G: AktorSetupGroup>(group: &G, value: impl Sized) {
    if let Err(panic) = crate::panic::drop_error(value) {
        let source = AktorFailureSource::GroupDriver;
        G::fail_startup(
            &group.killswitch(GroupCreation),
            AktorFailureInput::from_tree(source.er_add(panic)),
        );
    }
}
#[cfg(not(feature = "std"))]
fn discard<G: AktorSetupGroup>(_: &G, value: impl Sized) {
    drop(value);
}

async fn poll_start<G: AktorSetupGroup, F: Future>(
    group: &G,
    mut function: Pin<&mut F>,
) -> Option<Result<F::Output, Panicked>> {
    let kill = group.killswitch(GroupCreation);
    let mut stopping = Some(G::wait_stopping(&kill));
    let mut closed = group.wait_rollback();

    core::future::poll_fn(|cx| {
        // Mark `start` as running first so shutdown waits for this poll.
        G::set_start_poll(&kill, StartPoll::Running);
        if G::is_stopping(&kill) && G::failed_start(&kill).is_none() {
            return Poll::Ready(None);
        }

        let rolled_back = Pin::new(&mut closed).poll(cx).is_ready();
        if let Poll::Ready(output) = poll_caught(function.as_mut(), cx) {
            return Poll::Ready(Some(output));
        }

        if let Some(wait) = &mut stopping
            && Pin::new(wait).poll(cx).is_ready()
        {
            stopping = None;
        }

        let interrupted = G::is_stopping(&kill) && G::failed_start(&kill).is_none();
        if interrupted || rolled_back {
            return Poll::Ready(None);
        }

        // Keep `Running` on `Ready` so shutdown waits for the future's destructors.
        G::set_start_poll(&kill, StartPoll::Gone);
        Poll::Pending
    })
    .await
}

#[cfg(not(feature = "std"))]
fn poll_caught<F: Future>(
    function: Pin<&mut F>,
    cx: &mut Context<'_>,
) -> Poll<Result<F::Output, Panicked>> {
    function.poll(cx).map(Ok)
}

pub struct Unfinished<G: AktorSetupGroup> {
    kill: G::AktorKillSwitch,
    source: Option<AktorFailureSource<()>>,
}
impl<G: AktorSetupGroup> Unfinished<G> {
    fn record_failure<E: 'static>(&mut self, failure: &mut StartFailure<E>) {
        let Some(source) = self.source.take() else {
            return;
        };
        if failure.top.reason == AktorStartReason::Stopping || failure.top.failure_id.is_some() {
            return;
        }

        let id = G::record_start_failure(&self.kill, source, failure.er_snapshot());
        failure.top.failure_id = Some(id);
    }
}
impl<G: AktorSetupGroup> Drop for Unfinished<G> {
    fn drop(&mut self) {
        if let Some(source) = self.source.take() {
            G::start_dropped(&self.kill, source);
        }
    }
}

#[track_caller]
fn launch<G: AktorSetupGroup, A: Launch<G>, Place>(
    actor: A,
    needs: impl AktorNeeds<Place, A::Inputs>,
    group: G,
) -> AktorLaunch<G, A> {
    let kill = group.killswitch(GroupCreation);
    if G::is_stopping(&kill) {
        actor.refuse(&group, needs.hand_over());
        er_bail!(AktorStartReason::Stopping);
    }
    if let Some(foreign) = needs::foreign(needs.homes(), |id| G::has_actor(&kill, id)) {
        let foreign = group.foreign_needs(actor.actor_name(), A::KIND, foreign);
        actor.refuse(&group, needs.hand_over());
        return Err(foreign);
    }

    if let Err(invalid) = actor.validate() {
        let reason = er_new!(AktorStartReason::InvalidSetup(invalid));
        return Err(group.invalid_setup(actor.actor_name(), A::KIND, reason));
    }

    if let Some(refused) = group.refuses(A::KIND) {
        let reason = er_new!(AktorStartReason::SpawnFailed, refused);
        return Err(group.invalid_setup(actor.actor_name(), A::KIND, reason));
    }

    let context = AktorStartContext {
        group,
        caller: Location::caller(),
    };
    actor.launch(context, needs.hand_over())
}

#[track_caller]
fn start_one<'a, G: AktorSetupGroup, A: Launch<G>, Place, T>(
    group: &G,
    actor: A,
    needs: impl AktorNeeds<Place, A::Inputs>,
    wrap: fn(A::Given) -> T,
) -> AktorOneStart<'a, G, A::Ready, A::Given, A::Err, A::Shape, T> {
    let name = actor.actor_name();
    let mut group = group.registration();
    group.track_member();

    let mut unfinished = Unfinished {
        kill: group.killswitch(GroupCreation),
        source: Some(AktorFailureSource::actor(
            (),
            name,
            A::KIND,
            AktorPhase::Start,
        )),
    };

    let ready = match launch(actor, needs, group) {
        Ok(ready) => Some(ready),
        Err(mut failure) => {
            unfinished.record_failure(&mut failure);
            None
        }
    };

    AktorOneStart {
        ready,
        unfinished,
        wrap,
        app: PhantomData,
        shape: PhantomData,
    }
}

impl<G: AktorSetupGroup, Ready: Unpin, Given, E, Shape, T> Unpin
    for AktorOneStart<'_, G, Ready, Given, E, Shape, T>
{
}
impl<G, Ready, Given, E, Shape, T> Future for AktorOneStart<'_, G, Ready, Given, E, Shape, T>
where
    G: AktorSetupGroup,
    Ready: Future<Output = StartAnswer<Given>> + Unpin,
    E: 'static,
    Shape: AktorStartShape<E>,
    T: StartedActor,
{
    type Output = Shape::Started<T>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let Some(ready) = &mut self.ready else {
            return Poll::Pending;
        };
        let started = ready!(Pin::new(ready).poll(cx));
        self.ready = None;

        let answer = match started {
            Ok(given) => {
                self.unfinished.source = None;
                Ok((self.wrap)(given))
            }
            Err(mut failure) => {
                self.unfinished.record_failure(&mut failure);
                let Some((error, text)) = G::take_start_error(&self.unfinished.kill, &mut failure)
                else {
                    return Poll::Pending;
                };
                Err((*error.downcast().unwrap_or_else(|_| consumed()), text))
            }
        };
        Poll::Ready(Shape::started(answer))
    }
}

#[cfg(feature = "local")]
type LocalStart<'a, G, A> = AktorOneStart<
    'a,
    G,
    <A as Launch<G>>::Ready,
    <A as Launch<G>>::Given,
    <A as Launch<G>>::Err,
    <A as Launch<G>>::Shape,
>;

#[cfg(feature = "local")]
impl<G: AktorSetupGroup> AktorLocalStarting<G> {
    /// Start an actor with `()`, `&a` or `(&a, &b)` for `needs`. Aktor clones each handle for `start`.
    #[track_caller]
    pub fn start<A, Needs>(&self, actor: A, needs: Needs) -> LocalStart<'_, G, A>
    where
        A: Launch<G, Given: AktorMainGiven>,
        Needs: AktorNeeds<InApp, A::Inputs>,
    {
        start_one(&self.group, actor, needs, core::convert::identity)
    }
}

shows! {
    [G: AktorSetupGroup] StartupGuard<G>;
    ['a, G: AktorSetupGroup, Ready, Given, E, Shape, T] AktorOneStart<'a, G, Ready, Given, E, Shape, T>;
}
#[cfg(aktor_shared_group)]
shows! {
    [] CloseHandler;
    [] AktorAppSetup (setup => grace: setup.grace, process: setup.process);
}
#[cfg(aktor_shared_group)]
impl core::fmt::Debug for AktorOnClose {
    fn fmt(&self, formatter: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        formatter.write_str(match self {
            Self::ToApp => "ToApp",
            Self::Return => "Return",
            Self::Tell(_) => "Tell(..)",
        })
    }
}
#[cfg(aktor_shared_group)]
impl core::fmt::Debug for AktorRunnerSetup<'_> {
    fn fmt(&self, formatter: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::InApp { app, on_close } => formatter
                .debug_struct("InApp")
                .field("app", app)
                .field("on_close", on_close)
                .finish(),
            Self::Alone { grace, at_drop, .. } => formatter
                .debug_struct("Alone")
                .field("grace", grace)
                .field("at_drop", at_drop)
                .finish_non_exhaustive(),
        }
    }
}
#[cfg(feature = "local")]
shows! {
    [G] AktorLocalStarting<G>;
    [
        Clock: AktorGroupClock,
        Spawn: Fn(LocalFuture<'static, ()>) -> Spawned,
        Start: AktorStartFn<local::AktorStarting<Clock>, Started>,
        Close: FnOnce(AktorClosed) -> Closed,
        Spawned,
        Started,
        Closed
    ] AktorLocalAppSetup<Clock, Spawn, Start, Close, Spawned, Started, Closed> (setup => grace: setup.grace);
}
