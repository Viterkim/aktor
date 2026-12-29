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
#[cfg(aktor_works)]
use crate::{AktorKillSwitch, setup::work::AktorOwner};
#[cfg(aktor_shared_group)]
use crate::{
    CloseRecord,
    setup::runner::{AktorApp, AktorRunner},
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

/// Start the main actors. Dropping this future during startup closes the app.
#[track_caller]
pub fn aktor_main<S, Started, Form, Mode, SpawnForm>(
    setup: S,
) -> impl Future<Output = StartResult<AktorMain<Started::Value, S::Group>, Started::Err>>
where
    S: IntoMain<SpawnForm, Started = Started, Close: 'static>,
    S::Group: AktorShutdown<S::Close, S::Closed, Mode>,
    Started: AktorOutput<Form>,
{
    let (mut group, start, on_close) = setup.split();

    async move {
        let guard = begin(&mut group, on_close);
        let app = AktorMainStarting {
            group: group.registration(),
        };

        let (group, value) = run(group, guard, async move { start(&app).await }, None).await?;
        Ok(AktorMain {
            value,
            app: group.into_app(),
        })
    }
}

/// Start an app without actors. This is synchronous, starts no threads and can't fail.
#[cfg(aktor_shared_group)]
#[track_caller]
pub fn aktor_app(setup: AktorAppSetup) -> AktorMain {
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

    AktorMain {
        value: (),
        app: group.into_app(),
    }
}

/// Group threads and tasks so you can stop them all by dropping the runner.
/// A closed app returns a closed runner.
#[cfg(aktor_shared_group)]
#[track_caller]
pub fn aktor_empty_runner(
    app: &(impl AktorApp + ?Sized),
    on_close: AktorOnClose,
) -> AktorRunner<()> {
    let parent = app.application(GroupCreation);
    let mut group = AktorGroup::new_runner(parent.limit());

    let on_close = on_close.into_handler(&group);
    let mut guard = begin(&mut group, on_close);
    GroupCreation::attach_runner(&group, &parent);
    open_empty(&mut group);
    guard.0 = None;

    AktorRunner::new(group.killswitch(), (), AktorAtDrop::DontWait)
}

/// Create a runner for threads and tasks without an app. Starts no threads and can't fail.
///
/// Dropping the runner closes it. With [`AktorAtDrop::Wait`](AktorAtDrop) this blocks even in async code.
#[cfg(aktor_shared_group)]
#[track_caller]
pub fn aktor_own_runner(setup: AktorOwnRunnerSetup) -> AktorRunner {
    let AktorOwnRunnerSetup {
        on_close,
        grace,
        at_drop,
    } = setup;
    let mut group = AktorGroup::new_runner(grace);
    group.killswitch().set_on_failure(None);

    let mut guard = begin(&mut group, close_handler(on_close));
    open_empty(&mut group);
    guard.0 = None;

    AktorRunner::new(group.killswitch(), (), at_drop)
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

#[cfg(aktor_shared_group)]
impl<Start, Started> IntoMain<()> for AktorMainSetup<Start, Started>
where
    Start: AktorStartFn<AktorMainStarting, Started>,
{
    type Group = AktorGroup;
    type Start = Start;
    type Started = Started;
    type Close = CloseHandler;
    type Closed = ();

    fn split(self) -> (AktorGroup, Start, CloseHandler) {
        let group = AktorGroup::new_group(self.grace, self.process);
        group.killswitch().set_on_failure(Some(self.on_failure));

        (group, self.start, close_handler(self.on_close))
    }
}

#[cfg(feature = "local")]
impl<Clock, Spawn, Start, Close, Spawned, Started, Closed, SpawnForm> IntoMain<SpawnForm>
    for AktorLocalMainSetup<Clock, Spawn, Start, Close, Spawned, Started, Closed>
where
    Clock: AktorGroupClock,
    Spawn: Fn(LocalFuture<'static, ()>) -> Spawned + 'static,
    Spawned: AktorOutput<SpawnForm, Value = ()>,
    Start: AktorStartFn<local::AktorMainStarting<Clock>, Started>,
    Close: FnOnce(AktorClosed) -> Closed,
{
    type Group = local::AktorGroup<Clock>;
    type Start = Start;
    type Started = Started;
    type Close = Close;
    type Closed = Closed;

    fn split(self) -> (Self::Group, Start, Close) {
        let group = local::AktorGroup::spawned_by(
            self.grace,
            self.on_failure,
            spawner(self.spawn),
            self.failure_ids,
        );

        (group, self.start, self.on_close)
    }
}

/// Start a runner in this app. Dropping this future during startup closes the runner.
#[cfg(aktor_shared_group)]
#[track_caller]
pub fn aktor_runner<App, Start, Started, Form>(
    app: &App,
    setup: AktorRunnerSetup<Start, Started>,
) -> impl Future<Output = StartResult<AktorRunner<Started::Value>, Started::Err>>
+ use<App, Start, Started, Form>
where
    App: AktorApp + ?Sized,
    Start: AktorStartFn<AktorRunnerStarting, Started>,
    Started: AktorOutput<Form>,
{
    let parent = app.application(GroupCreation);
    let caller = Location::caller();
    let mut group = AktorGroup::new_runner(parent.limit());

    async move {
        let on_close = setup.on_close.into_handler(&group);
        let guard = begin(&mut group, on_close);
        GroupCreation::attach_runner(&group, &parent);

        let runner = AktorRunnerStarting {
            group: group.registration(),
        };
        let kill = group.killswitch();
        let started = run(
            group,
            guard,
            async move { (setup.start)(&runner).await },
            Some(caller),
        )
        .await;

        let (_, value) = started?;
        Ok(AktorRunner::new(kill, value, AktorAtDrop::DontWait))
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

async fn run<G: AktorSetupGroup, Started: AktorOutput<Form>, Form>(
    mut group: G,
    guard: StartupGuard<G>,
    function: impl Future<Output = Started>,
    runner: Option<&'static Location<'static>>,
) -> StartResult<(G, Started::Value), Started::Err> {
    let mut running = Running {
        guard,
        function: None,
    };
    let function = async move { function.await.into_answer() };
    let function = running.function.insert(Box::pin(function));
    let kill = group.killswitch(GroupCreation);
    let ran = !G::is_stopping(&kill);

    let result = poll_start(&group, function.as_mut()).await;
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
            StartExit::Error(core::any::type_name::<Started::Err>(), text)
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
    let (reason, text) = match closing.insert(group.rollback(guard, exit, runner)).await {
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
    if G::is_stopping(&kill) {
        return None;
    }

    let mut stopping = Some(G::wait_stopping(&kill));
    let mut closed = group.wait_rollback();

    core::future::poll_fn(|cx| {
        // Mark the poll before checking for shutdown or shutdown can miss it.
        G::set_start_poll(&kill, StartPoll::Running);
        if G::is_stopping(&kill) && G::failed_start(&kill).is_none() {
            return Poll::Ready(None);
        }

        if let Poll::Ready(output) = poll_caught(function.as_mut(), cx) {
            return Poll::Ready(Some(output));
        }

        if let Some(wait) = &mut stopping
            && Pin::new(wait).poll(cx).is_ready()
        {
            stopping = None;
        }

        let interrupted = G::is_stopping(&kill) && G::failed_start(&kill).is_none();
        if interrupted || Pin::new(&mut closed).poll(cx).is_ready() {
            return Poll::Ready(None);
        }

        // Only on Pending. On Ready shutdown has to wait for the future's destructors.
        G::set_start_poll(&kill, StartPoll::Between);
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

    let context = AktorStartContext {
        group,
        caller: Location::caller(),
    };
    actor.launch(context, needs.hand_over())
}

#[track_caller]
fn start_one<'a, G: AktorSetupGroup, A: Launch<G>, Place, T>(
    group: &'a G,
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
            G::mark_start_blocked(&self.unfinished.kill);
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
                    G::mark_start_blocked(&self.unfinished.kill);
                    return Poll::Pending;
                };
                Err((*error.downcast().unwrap_or_else(|_| consumed()), text))
            }
        };
        Poll::Ready(Shape::started(answer))
    }
}

type MainStart<'a, G, A> = AktorOneStart<
    'a,
    G,
    <A as Launch<G>>::Ready,
    <A as Launch<G>>::Given,
    <A as Launch<G>>::Err,
    <A as Launch<G>>::Shape,
>;

impl<G: AktorSetupGroup> AktorMainStarting<G> {
    /// Pass `()`, `&a` or `(&a, &b)` for `needs`. The actor's `start` gets a clone of each handle.
    #[track_caller]
    pub fn start<A, Needs>(&self, actor: A, needs: Needs) -> MainStart<'_, G, A>
    where
        A: Launch<G, Given: AktorMainGiven>,
        Needs: AktorNeeds<InMain, A::Inputs>,
    {
        start_one(&self.group, actor, needs, core::convert::identity)
    }
}

#[cfg(aktor_works)]
macro_rules! starting {
    ($($starting:ty),+) => {
        $(impl AktorOwner for $starting {
            fn owner(&self) -> AktorKillSwitch {
                self.group.killswitch()
            }
        })+
    };
}
#[cfg(aktor_works)]
starting!(
    AktorMainStarting,
    &AktorMainStarting,
    AktorRunnerStarting,
    &AktorRunnerStarting
);

#[cfg(aktor_shared_group)]
type RunnerStart<'a, A> = AktorOneStart<
    'a,
    AktorGroup,
    <A as Launch<AktorGroup>>::Ready,
    <A as Launch<AktorGroup>>::Given,
    <A as Launch<AktorGroup>>::Err,
    <A as Launch<AktorGroup>>::Shape,
    <<A as Launch<AktorGroup>>::Given as AktorRunnerGiven>::Safe,
>;

#[cfg(aktor_shared_group)]
impl AktorRunnerStarting {
    /// Pass `()`, `&a` or `(&a, &b)` for `needs`. The actor's `start` gets plain handles to those actors.
    #[track_caller]
    pub fn start<A, Needs>(&self, actor: A, needs: Needs) -> RunnerStart<'_, A>
    where
        A: Launch<AktorGroup, Given: AktorRunnerGiven>,
        Needs: AktorNeeds<InRunner, A::Inputs>,
    {
        start_one(&self.group, actor, needs, AktorRunnerGiven::safe)
    }

    /// Calls on the plain handle return the function's result without `AktorRunnerEnded`.
    ///
    /// Keep the handle inside the runner! Calling it after shutdown panics. An actor from another runner fails startup.
    #[track_caller]
    pub fn inside<H: needs::AktorPlainHandle>(&self, actor: &crate::AktorInRunner<H>) -> H {
        if let Err(foreign) = needs::check_inside(actor, &self.group) {
            self.group.killswitch().fail_startup(foreign);
        }

        actor.handle.clone()
    }
}

shows! {
    [G] AktorMainStarting<G>;
    [G: AktorSetupGroup] StartupGuard<G>;
    ['a, G: AktorSetupGroup, Ready, Given, E, Shape, T] AktorOneStart<'a, G, Ready, Given, E, Shape, T>;
}
#[cfg(aktor_shared_group)]
shows! {
    [] CloseHandler;
    [] AktorRunnerStarting;
    [Start: AktorStartFn<AktorMainStarting, Started>, Started] AktorMainSetup<Start, Started> (setup =>
        grace: setup.grace,
        process: setup.process
    );
    [] AktorAppSetup (setup => grace: setup.grace, process: setup.process);
    [Start: AktorStartFn<AktorRunnerStarting, Started>, Started] AktorRunnerSetup<Start, Started> (setup =>
        on_close: setup.on_close
    );
    [] AktorOwnRunnerSetup (setup => grace: setup.grace, at_drop: setup.at_drop);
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
#[cfg(feature = "local")]
shows! {
    [
        Clock: AktorGroupClock,
        Spawn: Fn(LocalFuture<'static, ()>) -> Spawned,
        Start: AktorStartFn<local::AktorMainStarting<Clock>, Started>,
        Close: FnOnce(AktorClosed) -> Closed,
        Spawned,
        Started,
        Closed
    ] AktorLocalMainSetup<Clock, Spawn, Start, Close, Spawned, Started, Closed> (setup => grace: setup.grace);
}
