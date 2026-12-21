use super::*;
#[cfg(feature = "std")]
use crate::panic::poll_caught;
#[cfg(aktor_shared_group)]
use crate::setup::runner::{AktorApp, AktorRunner};
use crate::{
    AktorFailureInput, AktorFailureSource, AktorJobOutput, AktorPhase,
    setup::{
        GroupCreation, LaunchError, StartFailure, group::AktorLaunch, impls::validation_error,
        shutdown::AktorShutdown,
    },
    start_context::AktorStartContext,
};
#[cfg(feature = "local")]
use crate::{local::clock::AktorGroupClock, setup::kind::spawner};
use alloc::{boxed::Box, format};
use core::{
    marker::PhantomData,
    panic::Location,
    pin::Pin,
    task::{Context, Poll},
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
        Ok(AktorMain { value, group })
    }
}

#[cfg(aktor_shared_group)]
impl<Start, Close, Started, Closed> IntoMain<()> for AktorMainSetup<Start, Close, Started, Closed>
where
    Start: AktorStartFn<AktorMainStarting, Started>,
    Close: FnOnce(AktorShutdownReport) -> Closed,
{
    type Group = AktorGroup;
    type Start = Start;
    type Started = Started;
    type Close = Close;
    type Closed = Closed;

    fn split(self) -> (AktorGroup, Start, Close) {
        #[cfg(not(target_family = "wasm"))]
        let group = AktorGroup::new_group(self.grace.duration, self.grace.process);
        #[cfg(target_family = "wasm")]
        let group = AktorGroup::with_grace(self.grace);

        (group, self.start, self.on_close)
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
    Close: FnOnce(AktorShutdownReport) -> Closed,
{
    type Group = local::AktorGroup<Clock>;
    type Start = Start;
    type Started = Started;
    type Close = Close;
    type Closed = Closed;

    fn split(self) -> (Self::Group, Start, Close) {
        let group = local::AktorGroup::spawned_by(
            self.grace,
            spawner(self.spawn),
            #[cfg(aktor_host_producer)]
            self.producer,
        );

        (group, self.start, self.on_close)
    }
}

/// If you drop this during startup, the runner closes.
#[cfg(aktor_shared_group)]
#[track_caller]
pub fn aktor_runner<App, Start, Close, Started, Closed, Form, Mode>(
    app: &App,
    setup: AktorRunnerSetup<Start, Close, Started, Closed>,
) -> impl Future<Output = StartResult<AktorRunner<Started::Value>, Started::Err>>
+ use<App, Start, Close, Started, Closed, Form, Mode>
where
    App: AktorApp + ?Sized,
    Start: AktorStartFn<AktorRunnerStarting, Started>,
    Close: FnOnce(AktorShutdownReport) -> Closed + 'static,
    Started: AktorJobOutput<Form>,
    AktorGroup: AktorShutdown<Close, Closed, Mode>,
{
    let parent = app.application(GroupCreation);
    let caller = Location::caller();
    let mut group = AktorGroup::new_group(
        setup.grace,
        #[cfg(not(target_family = "wasm"))]
        crate::AktorProcess::KeepRunning,
    );

    async move {
        let guard = begin(&mut group, setup.on_close);
        GroupCreation::attach_runner(&group, &parent);

        let runner = AktorRunnerStarting {
            group: group.registration(),
        };
        let (group, value) = run(
            group,
            guard,
            async move { (setup.start)(&runner).await },
            Some(caller),
        )
        .await?;
        Ok(AktorRunner::new(group.killswitch(), value))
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

struct Abandon<G: AktorSetupGroup>(Option<G>);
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
            G::stop(&group.killswitch(GroupCreation));
            discard(group, function);
        }
    }
}

#[cfg(feature = "std")]
type Panicked = Box<dyn core::any::Any + Send>;
#[cfg(not(feature = "std"))]
type Panicked = Infallible;

enum Said<E> {
    Error(E, String),
    #[cfg(feature = "std")]
    Panicked(Panicked),
    Nothing,
}

#[cfg(feature = "std")]
#[derive(Er)]
struct StartPanicked;

async fn run<G: AktorSetupGroup, Started: AktorJobOutput<Form>, Form>(
    mut group: G,
    guard: Abandon<G>,
    function: impl Future<Output = Started>,
    #[cfg_attr(not(feature = "std"), expect(unused_variables))] runner: Option<
        &'static Location<'static>,
    >,
) -> StartResult<(G, Started::Value), Started::Err> {
    let mut running = Running {
        guard,
        function: None,
    };
    let function = running.function.insert(Box::pin(function));
    let ended = follow(&group, function.as_mut()).await;
    discard(&group, running.function.take());

    let said = match ended {
        None => Said::Nothing,
        #[cfg(feature = "std")]
        Some(Err(payload)) => Said::Panicked(payload),
        #[cfg(not(feature = "std"))]
        Some(Err(never)) => match never {},
        Some(Ok(output)) => match output.into_job() {
            Err((error, text)) => Said::Error(error, text),
            Ok(value) if group.commit_start() => {
                group.begin_work();
                running.guard.0 = None;
                return Ok((group, value));
            }
            Ok(value) => {
                discard(&group, value);
                Said::Nothing
            }
        },
    };

    let kill = group.killswitch(GroupCreation);
    G::stop(&kill);
    group.wait_rollback().await;
    let report = group.accept_failure().await;
    running.guard.0 = None;

    Err(match said {
        #[cfg(feature = "std")]
        Said::Panicked(payload) if let Some(caller) = runner => {
            let panic = er_new!(StartPanicked, crate::panic::panic_report(payload)).er_at(caller);
            let text: Vec<_> = core::iter::once(crate::report::text(panic.er_snapshot()))
                .chain(report.problems())
                .collect();

            (AktorStartError::Failed, text.join("\n"))
        }
        #[cfg(feature = "std")]
        Said::Panicked(payload) => {
            for failure in &report.failures {
                crate::report::report_after_callback(failure);
            }
            std::panic::resume_unwind(payload)
        }
        Said::Nothing => (AktorStartError::Failed, crate::report::startup(report)),
        Said::Error(_, text) if !G::start_failed_it(&kill) && died(&report) => {
            let text = format!("{}\n{text}", crate::report::startup(report));
            (AktorStartError::Failed, text)
        }
        Said::Error(error, text) => (
            AktorStartError::Application(error),
            crate::report::application_error(report, text),
        ),
    })
}

fn died(report: &AktorShutdownReport) -> bool {
    report.failures.iter().any(|failure| {
        let AktorFailureSource::Actor { id, phase, .. } = &failure.source else {
            return false;
        };

        // A call that's still running at the grace gets cut, that's only because we were closing.
        let cut = report
            .actors
            .iter()
            .any(|actor| actor.id == *id && actor.ran_past_grace());
        !cut && crashed(phase)
    })
}

fn crashed(phase: &AktorPhase) -> bool {
    match phase {
        #[cfg(feature = "std")]
        AktorPhase::Call { .. } | AktorPhase::Interval => true,
        AktorPhase::Runner => true,
        AktorPhase::Background | AktorPhase::Start | AktorPhase::End | AktorPhase::Drop => false,
        #[cfg(any(aktor_dedicated, feature = "bevy", aktor_browser_local))]
        AktorPhase::Join => false,
        #[cfg(all(
            feature = "wasm_browser_workers",
            target_family = "wasm",
            target_os = "unknown"
        ))]
        AktorPhase::Worker(crate::AktorWorkerPhase::Transport) => true,
        #[cfg(all(
            feature = "wasm_browser_workers",
            target_family = "wasm",
            target_os = "unknown"
        ))]
        AktorPhase::Worker(crate::AktorWorkerPhase::Setup | crate::AktorWorkerPhase::Cleanup) => {
            false
        }
    }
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
        if G::is_stopping(&kill) && !G::start_failed_it(&kill) {
            return Poll::Ready(None);
        }

        if let Poll::Ready(output) = poll_caught(function.as_mut(), cx) {
            return Poll::Ready(Some(output));
        }
        group.begin_work();

        if let Some(wait) = &mut stopping
            && Pin::new(wait).poll(cx).is_ready()
        {
            stopping = None;
        }

        // After a failed start the function still gets to return its own error.
        let died = G::is_stopping(&kill) && !G::start_failed_it(&kill);
        if died || Pin::new(&mut closed).poll(cx).is_ready() {
            return Poll::Ready(None);
        }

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
impl<G: AktorSetupGroup> Drop for Unfinished<G> {
    fn drop(&mut self) {
        let Some(source) = self.source.take() else {
            return;
        };
        if G::is_stopping(&self.kill) {
            return;
        }

        let failure = er_new!(source, "its start was dropped before it was done");
        G::fail_startup(&self.kill, AktorFailureInput::from_tree(failure));
    }
}

#[track_caller]
fn launch<G: AktorSetupGroup, A: Launch<G>, Place>(
    actor: A,
    needs: impl AktorNeeds<Place, A::Inputs>,
    group: G,
    source: AktorFailureSource<()>,
) -> AktorLaunch<G, A> {
    if G::is_stopping(&group.killswitch(GroupCreation)) {
        er_bail!(LaunchError::new(crate::AktorStartReason::Stopping));
    }

    needs::check(&needs, &group, source)?;
    if let Err(invalid) = actor.validate() {
        let reason = er_new!(crate::AktorStartReason::InvalidSetup(invalid));
        return Err(validation_error(
            &group,
            actor.actor_name(),
            A::KIND,
            reason,
        ));
    }

    let context = AktorStartContext {
        group,
        caller: Location::caller(),
    };
    actor.launch(context, needs.hand_over())
}

fn identify<G: AktorSetupGroup, E: 'static>(
    kill: &G::AktorKillSwitch,
    source: AktorFailureSource<()>,
    failure: &mut StartFailure<E>,
) {
    if failure.top.reason == crate::AktorStartReason::Stopping || failure.top.failure_id.is_some() {
        return;
    }

    failure.top.failure_id = G::startup_id(kill);
    if failure.top.failure_id.is_none() {
        let evidence = source.er_save("startup", failure.er_snapshot());
        let id = G::fail_startup(kill, AktorFailureInput::from_tree(evidence));
        failure.top.failure_id = Some(id);
    }
}

#[track_caller]
fn start_one<'a, G: AktorSetupGroup, A: Launch<G>, Place, T>(
    group: &'a G,
    actor: A,
    needs: impl AktorNeeds<Place, A::Inputs>,
    wrap: fn(A::Given) -> T,
) -> AktorOneStart<'a, G, A::Ready, A::Given, A::Err, A::Shape, T> {
    let mut group = group.registration();
    group.track_member();

    let kill = group.killswitch(GroupCreation);
    let source = AktorFailureSource::actor((), actor.actor_name(), A::KIND, AktorPhase::Start);
    let unfinished = Unfinished::<G> {
        kill: kill.clone(),
        source: Some(source.clone()),
    };

    let mut launched = launch(actor, needs, group, source.clone());
    if let Err(failure) = &mut launched {
        identify::<G, _>(&kill, source, failure);
    }

    AktorOneStart {
        launched: Some(launched),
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
    Ready: Future<Output = Result<Given, StartFailure<E>>> + Unpin,
    E: 'static,
    Shape: AktorStartShape<E>,
{
    type Output = Shape::Started<T>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let started = match self.launched.take() {
            Some(Ok(mut ready)) => match Pin::new(&mut ready).poll(cx) {
                Poll::Ready(started) => started,
                Poll::Pending => {
                    self.launched = Some(Ok(ready));
                    return Poll::Pending;
                }
            },
            Some(Err(failure)) => Err(failure),
            None => return Poll::Pending,
        };
        let source = self.unfinished.source.take();

        let mut failure = match started {
            Ok(given) => return Poll::Ready(Shape::started(Ok((self.wrap)(given)))),
            Err(failure) => failure,
        };
        let kill = &self.unfinished.kill;
        if let Some(source) = source {
            identify::<G, _>(kill, source, &mut failure);
        }

        // Without an error of its own it never answers. The app is closing then, and that drops the function.
        let Some(error) = failure.top.init.take() else {
            return Poll::Pending;
        };

        let text = failure
            .top
            .failure_id
            .and_then(|id| G::failure_text(kill, id))
            .unwrap_or_else(|| crate::report::text(failure.er_snapshot()));
        Poll::Ready(Shape::started(Err((error, text))))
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
}
