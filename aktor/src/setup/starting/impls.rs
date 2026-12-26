use super::{
    failed::{GaveUp, NotUp, Panicked, Said},
    *,
};
#[cfg(feature = "std")]
use crate::panic::poll_caught;
#[cfg(aktor_works)]
use crate::setup::work::AktorOwner;
use crate::{
    AktorExecution, AktorFailureInput, AktorFailureSource, AktorJobOutput, AktorPhase,
    AktorStartReason,
    message::consumed,
    setup::{GroupCreation, group::AktorLaunch, shutdown::AktorShutdown},
    start_context::{AktorStartContext, StartPoll},
};
#[cfg(aktor_shared_group)]
use crate::{
    AktorKillSwitch, CloseRecord,
    setup::runner::{AktorApp, AktorRunner},
    start_context::StartScope,
    turn::Turn,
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

/// If you drop this during startup, everything that's up closes.
#[track_caller]
pub fn aktor_main<S, Started, Form, Mode, SpawnForm>(
    setup: S,
) -> impl Future<Output = StartResult<AktorMain<Started::Value, S::Group>, Started::Err>>
where
    S: IntoMain<SpawnForm, Started = Started, Close: 'static>,
    S::Group: AktorShutdown<S::Close, S::Closed, Mode>,
    Started: AktorJobOutput<Form>,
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

/// An app that starts empty, for runners, threads and tasks. It can't fail, needs no async and starts no thread by
/// itself.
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
    group.killswitch().hears(Some(on_failure));

    let mut guard = begin(&mut group, tells(on_close));
    open_empty(&mut group);
    guard.0 = None;

    AktorMain {
        value: (),
        app: group.into_app(),
    }
}

/// A runner without actors, for threads and tasks that stop together. Dropping it closes it, like any other runner.
/// In an app that's closed already it's closed too.
#[cfg(aktor_shared_group)]
#[track_caller]
pub fn aktor_empty_runner(
    app: &(impl AktorApp + ?Sized),
    setup: AktorEmptyRunnerSetup,
) -> AktorRunner<()> {
    let parent = app.application(GroupCreation);
    let mut group = AktorGroup::new_runner(setup.grace.of(&parent));

    let on_close = setup.on_close.told();
    let mut guard = begin(&mut group, on_close);
    GroupCreation::attach_runner(&group, &parent);
    open_empty(&mut group);
    guard.0 = None;

    AktorRunner::new(group.killswitch(), (), AktorAtDrop::DontWait)
}

/// A runner of its own, for threads and tasks in code that has no app. It can't fail and starts no thread by itself.
///
/// Dropping it closes it. With [`AktorAtDrop::Wait`] the drop blocks its thread until everything is done, also in async
/// code.
#[cfg(aktor_shared_group)]
#[track_caller]
pub fn aktor_own_runner(setup: AktorOwnRunnerSetup) -> AktorRunner {
    let AktorOwnRunnerSetup {
        on_close,
        grace,
        at_drop,
    } = setup;
    let mut group = AktorGroup::new_runner(grace);
    group.killswitch().hears(None);

    let mut guard = begin(&mut group, tells(on_close));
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
pub enum Told {
    #[cfg(not(target_family = "wasm"))]
    Tells(Box<dyn FnOnce(CloseRecord) + Send>),
    #[cfg(target_family = "wasm")]
    Tells(Box<dyn FnOnce(CloseRecord)>),
    ToApp,
}

#[cfg(all(aktor_shared_group, not(target_family = "wasm")))]
fn tells(on_close: Box<dyn FnOnce(AktorClosed) + Send>) -> Told {
    Told::Tells(Box::new(move |report| on_close(report.into_closed())))
}
#[cfg(all(aktor_shared_group, target_family = "wasm"))]
fn tells(on_close: Box<dyn FnOnce(AktorClosed)>) -> Told {
    Told::Tells(Box::new(move |report| on_close(report.into_closed())))
}

#[cfg(aktor_shared_group)]
impl AktorOnClose {
    fn told(self) -> Told {
        match self {
            Self::Tell(on_close) => tells(on_close),
            Self::ToApp => Told::ToApp,
        }
    }
}

#[cfg(aktor_shared_group)]
impl AktorGrace {
    fn of(self, parent: &AktorKillSwitch) -> Duration {
        match self {
            Self::LikeApp => parent.app().grace(),
            Self::Own(grace) => grace,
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
    type Close = Told;
    type Closed = ();

    fn split(self) -> (AktorGroup, Start, Told) {
        let group = AktorGroup::new_group(self.grace, self.process);
        group.killswitch().hears(Some(self.on_failure));

        (group, self.start, tells(self.on_close))
    }
}

#[cfg(feature = "local")]
impl<Clock, Spawn, Start, Close, Spawned, Started, Closed, SpawnForm> IntoMain<SpawnForm>
    for AktorLocalMainSetup<Clock, Spawn, Start, Close, Spawned, Started, Closed>
where
    Clock: AktorGroupClock,
    Spawn: Fn(LocalFuture<'static, ()>) -> Spawned + 'static,
    Spawned: AktorJobOutput<SpawnForm, Value = ()>,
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

/// If you drop this during startup, the runner closes.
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
    Started: AktorJobOutput<Form>,
{
    let parent = app.application(GroupCreation);
    let caller = Location::caller();
    let mut group = AktorGroup::new_runner(setup.grace.of(&parent));

    async move {
        let on_close = setup.on_close.told();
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

        // A refused runner has no parent and only knows that somebody asked it to close, so the app has to agree.
        if let Err((AktorStartError::Stopped | AktorStartError::Crashed, _)) = &started
            && kill.closed_by_quit()
            && parent.closed_by_quit()
        {
            Turn::mark_quit();
        }

        let (_, value) = started?;
        Ok(AktorRunner::new(kill, value, AktorAtDrop::DontWait))
    }
}

fn begin<G, Close, Closed, Mode>(group: &mut G, on_close: Close) -> Abandon<G>
where
    G: AktorSetupGroup + AktorShutdown<Close, Closed, Mode>,
{
    let guard = Abandon(Some(group.registration()));
    group.begin_start(GroupCreation);
    let began = AktorShutdown::on_shutdown(group, on_close)
        .er_with(|error| error.start_reason())
        .and_then(|()| group.start_driver());
    let Err(error) = began else {
        return guard;
    };

    let kill = group.killswitch(GroupCreation);
    if G::startup_id(&kill).is_none() {
        let failure = AktorFailureSource::GroupDriver.er_add(error);
        G::fail_startup(&kill, AktorFailureInput::from_tree(failure));
    }
    guard
}

pub struct Abandon<G: AktorSetupGroup>(pub Option<G>);
impl<G: AktorSetupGroup> Drop for Abandon<G> {
    fn drop(&mut self) {
        if let Some(group) = &self.0 {
            group.abandon_start(GroupCreation);
            G::stop(&group.killswitch(GroupCreation));
        }
    }
}

struct Running<G: AktorSetupGroup, F> {
    guard: Abandon<G>,
    function: Option<Pin<Box<F>>>,
}
impl<G: AktorSetupGroup, F> Drop for Running<G, F> {
    fn drop(&mut self) {
        if let (Some(group), Some(function)) = (&self.guard.0, self.function.take()) {
            let kill = group.killswitch(GroupCreation);
            // Dropping the function runs the user's code too, and the close has to wait for that.
            G::marks_start(&kill, StartPoll::Running);
            G::stop(&kill);
            discard(group, function);
            G::marks_start(&kill, StartPoll::Gone);
        }
    }
}

async fn run<G: AktorSetupGroup, Started: AktorJobOutput<Form>, Form>(
    mut group: G,
    guard: Abandon<G>,
    function: impl Future<Output = Started>,
    runner: Option<&'static Location<'static>>,
) -> StartResult<(G, Started::Value), Started::Err> {
    let mut running = Running {
        guard,
        function: None,
    };
    let function = async move { function.await.into_job() };
    let function = running.function.insert(Box::pin(function));
    let kill = group.killswitch(GroupCreation);
    let ran = !G::is_stopping(&kill);
    let ended = follow(&group, function.as_mut()).await;
    G::marks_start(&kill, StartPoll::Running);
    discard(&group, running.function.take());

    // Locals drop in reverse. When this gets dropped half way, `error` has to go before `closing` lets `on_close` run.
    let mut closing = None;
    let mut error = None;
    let said = match ended {
        None => Said::Nothing,
        #[cfg(feature = "std")]
        Some(Err(payload)) => Said::Panicked(payload),
        #[cfg(not(feature = "std"))]
        Some(Err(never)) => match never {},
        Some(Ok(Err((own, text)))) => {
            error = Some(own);
            Said::Error(core::any::type_name::<Started::Err>(), text)
        }
        Some(Ok(Ok(value))) if group.commit_start() => {
            G::marks_start(&kill, StartPoll::Gone);
            running.guard.0 = None;
            return Ok((group, value));
        }
        Some(Ok(Ok(value))) => {
            discard(&group, value);
            Said::TooLate
        }
    };

    let guard = Abandon(running.guard.0.take());
    let not_up = NotUp { said, ran, runner };
    let (why, text) = match closing.insert(group.gives_up(guard, not_up)).await {
        GaveUp::Heard(why, text) => (why, text),
        #[cfg(feature = "std")]
        GaveUp::Panicked(payload) => crate::panic::resume(payload),
    };
    let why = match why {
        AktorStartError::Failed(()) => AktorStartError::Failed(error.unwrap_or_else(|| consumed())),
        AktorStartError::NeverRan => AktorStartError::NeverRan,
        AktorStartError::Crashed => AktorStartError::Crashed,
        AktorStartError::Stopped => AktorStartError::Stopped,
    };
    Err((why, text))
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

async fn follow<G: AktorSetupGroup, F: Future>(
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
        // Marked before we look, or a close can miss the poll that's about to run.
        G::marks_start(&kill, StartPoll::Running);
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

        // After a failed start the function still gets to return its own error.
        let died = G::is_stopping(&kill) && G::failed_start(&kill).is_none();
        if died || Pin::new(&mut closed).poll(cx).is_ready() {
            return Poll::Ready(None);
        }

        // It stays `Running` on the other returns, because dropping the function runs the user's code too.
        G::marks_start(&kill, StartPoll::Between);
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
    fn identify<E: 'static>(&mut self, failure: &mut StartFailure<E>) {
        let Some(source) = self.source.take() else {
            return;
        };
        if failure.top.reason == AktorStartReason::Stopping || failure.top.failure_id.is_some() {
            return;
        }

        let id = G::name_failure(&self.kill, source, failure.er_snapshot());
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
fn attempt<G: AktorSetupGroup>(group: &G, name: &str, kind: AktorExecution) -> (G, Unfinished<G>) {
    let mut group = group.registration();
    group.track_member();

    let unfinished = Unfinished {
        kill: group.killswitch(GroupCreation),
        source: Some(AktorFailureSource::actor((), name, kind, AktorPhase::Start)),
    };
    (group, unfinished)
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
    let (group, mut unfinished) = attempt(group, actor.actor_name(), A::KIND);
    let ready = match launch(actor, needs, group) {
        Ok(ready) => Some(ready),
        Err(mut failure) => {
            unfinished.identify(&mut failure);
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
        // Without an error of its own the start never answers. The app is closing then, and that drops the function.
        let Some(ready) = &mut self.ready else {
            G::start_never_returns(&self.unfinished.kill);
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
                self.unfinished.identify(&mut failure);
                let Some((error, text)) = G::own_error(&self.unfinished.kill, &mut failure) else {
                    G::start_never_returns(&self.unfinished.kill);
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
    /// `needs` are the actors it can call, `()`, `&a` or `(&a, &b)`. You get their handles as arguments in its `start`.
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
    /// `needs` are the actors it can call, `()`, `&a` or `(&a, &b)`. You get their handles as arguments in its `start`.
    #[track_caller]
    pub fn start<A, Needs>(&self, actor: A, needs: Needs) -> RunnerStart<'_, A>
    where
        A: Launch<AktorGroup, Given: AktorRunnerGiven>,
        Needs: AktorNeeds<InRunner, A::Inputs>,
    {
        start_one(&self.group, actor, needs, AktorRunnerGiven::safe)
    }

    /// The plain handle of an actor in this runner, for a thread or a task in the same runner. Its calls give you what
    /// the function returns, without the `AktorRunnerEnded` around it.
    ///
    /// Don't let it out of the runner, a call through it panics when the runner is closed. An actor from another runner
    /// fails this start.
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
    [G: AktorSetupGroup] Abandon<G>;
    ['a, G: AktorSetupGroup, Ready, Given, E, Shape, T] AktorOneStart<'a, G, Ready, Given, E, Shape, T>;
}
#[cfg(aktor_shared_group)]
shows! {
    [] Told;
    [] AktorRunnerStarting;
    [Start: AktorStartFn<AktorMainStarting, Started>, Started] AktorMainSetup<Start, Started> (setup =>
        grace: setup.grace,
        process: setup.process
    );
    [] AktorAppSetup (setup => grace: setup.grace, process: setup.process);
    [Start: AktorStartFn<AktorRunnerStarting, Started>, Started] AktorRunnerSetup<Start, Started> (setup =>
        on_close: setup.on_close,
        grace: setup.grace
    );
    [] AktorEmptyRunnerSetup (setup => on_close: setup.on_close, grace: setup.grace);
    [] AktorOwnRunnerSetup (setup => grace: setup.grace, at_drop: setup.at_drop);
}
#[cfg(aktor_shared_group)]
impl core::fmt::Debug for AktorOnClose {
    fn fmt(&self, formatter: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        formatter.write_str(match self {
            Self::ToApp => "ToApp",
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
