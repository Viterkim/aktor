use super::*;
use crate::{
    AktorHooks, AktorOpened, AktorOutput, AktorRole, AktorWebWorkerContract, AktorWebWorkerStart,
    group::shutdown::sleep_until,
    local::hooks::{CallHooks, Intervals, Turn},
    panic::{Caught, panic_report, poll_caught},
    report::Panicked,
    setup::{
        AktorUserError, arguments::LocalStart, closures::AktorEndCall, kind::BrowserWebWorker,
    },
    stopping::{LocalStop, WORKER},
};
use core::task::Poll;
use server::{
    HookPanic, MessageListener, PANICS, POLLED, ServerSetup, report_stop_panics, respond, scope,
};
use std::panic::AssertUnwindSafe;
use wasm_bindgen::prelude::*;
use web_sys::DedicatedWorkerGlobalScope;

pub struct AktorServe<Init, End = ()> {
    /// Initialize the actor with the page's `Config`.
    /// The return type must match `AktorWebWorkerContract::Start`.
    pub start: Init,
    /// Clean up the actor state or use `()` to drop it.
    /// The page receives the full report if cleanup fails.
    pub end: End,
}
impl<Init, End> AktorServe<Init, End> {
    pub fn hooks<S: 'static>(
        self,
        hooks: AktorHooks<S, BrowserWebWorker>,
    ) -> AktorServeWithHooks<S, Init, End> {
        AktorServeWithHooks { setup: self, hooks }
    }
}

pub struct AktorServeWithHooks<S: 'static, Init, End> {
    setup: AktorServe<Init, End>,
    hooks: AktorHooks<S, BrowserWebWorker>,
}

#[derive(Er)]
struct NotServedErr {
    state: &'static str,
    msg: &'static str,
}
async fn configuration<S: AktorWebWorkerContract, Role: 'static>()
-> ErResult<(S::Config, ServerSetup), WorkerCause> {
    let scope = scope().er(WorkerCause::setup)?;
    if !S::SERVED {
        er_bail!(
            WorkerCause::Setup,
            NotServedErr::new(
                core::any::type_name::<S>(),
                "`SERVED` is false, so this build excludes the actor's \
                 functions. Build the worker with the feature specified by `AktorWebWorkerContract::SERVED`",
            )
        );
    }

    let registry = AktorRegistry::for_actor::<S, Role>()?;
    let build = registry.worker_build::<S>();
    let config = receive_config(&scope, build).await?;

    Ok((config, ServerSetup { scope, registry }))
}

async fn receive_config<Config: Pak + 'static>(
    scope: &DedicatedWorkerGlobalScope,
    build: WorkerBuild,
) -> ErResult<Config, WorkerCause> {
    let (sender, config) = oneshot::channel();
    let mut sender = Some(sender);
    let port = Port::new(scope);
    let callback = Closure::own_assert_unwind_safe(move |event: MessageEvent| {
        let Some(sender) = sender.take() else {
            return;
        };
        let result: ErResult<Config, WorkerCause> = (|| {
            let (input, bytes) = read_frame(&port, &event, Incoming::payload, |_| None)?;
            match input {
                Incoming::Initialize { .. } => decode(&bytes).er(WorkerCause::codec),
                Incoming::Shutdown { .. } => er_bail!(WorkerCause::Closed),
                Incoming::Call { .. } | Incoming::GaveUp { .. } | Incoming::Closing => {
                    er_bail!(input.unexpected("Initialize"))
                }
            }
        })();

        let _ = sender.send(result);
    });

    let _listener = MessageListener::new(scope.clone(), callback);

    respond(
        scope,
        Outgoing::Configure {
            version: VERSION,
            build,
        },
    )?;
    config.await.er(WorkerCause::closed)?
}

fn init_not_run(error: WireFailure, release: impl FnOnce()) -> WireFailure {
    report_start_failure(error, release, |error| Outgoing::InitNotRun {
        version: VERSION,
        error,
    })
}

#[derive(Er)]
struct StartNoticeErr;
fn report_start_failure(
    failure: WireFailure,
    release: impl FnOnce(),
    notice: impl FnOnce(WireFailure) -> Outgoing,
) -> WireFailure {
    let sent = match scope() {
        Ok(scope) => server::send_start_failure(&scope, notice(failure.clone()), release).er(()),
        Err(scope) => Err(er_new!(StartNoticeErr, scope)),
    };

    match sent {
        Ok(()) => failure,
        Err(post) => WireFailure::from_tree(
            er_new!(failure.cause, post).er_save("unsent worker report", failure.report),
        ),
    }
}

#[diagnostic::on_unimplemented(
    message = "invalid setup for `aktor_serve::<{S}>`",
    label = "expected `AktorServe {{ start, end }}`, optionally wrapped in `AktorRole`"
)]
pub trait WorkerInit<S: AktorWebWorkerContract, Signature> {
    type Role: 'static;

    fn start(
        self,
        config: S::Config,
        setup: ServerSetup,
    ) -> impl Future<Output = Result<(), WireFailure>>;
}

// Rust only allows the nested `impl Sized` behind an associated type.
// The associated type lets callers write `aktor_serve::<Store>` without a second type argument.
pub trait Itself {
    type Itself;
    fn itself(self) -> Self::Itself;
}
impl<T> Itself for T {
    type Itself = T;

    fn itself(self) -> T {
        self
    }
}

fn install_panic_hook() {
    crate::js::REPORT_PANIC.set(Some(|panic| {
        let polling = match POLLED.get() {
            Polled::Nothing => false,
            Polled::Actor | Polled::Call(_) | Polled::Turn | Polled::End => true,
        };

        if cfg!(panic = "abort") {
            report_crash(
                Crash::Panicked(vec![panic]),
                ScriptExit::Aborted,
                POLLED.take(),
            );
        } else if polling {
            record_panic(panic, false);
        } else {
            record_panic(panic.clone(), true);
            report_crash(
                Crash::Panicked(vec![panic]),
                ScriptExit::Running,
                Polled::Nothing,
            );
        }
    }));
    crate::panic::listen();

    if let Err(error) = report_thrown() {
        server::log_error(&error.er_report());
    }
}

fn record_panic(panic: Panicked, reported: bool) {
    PANICS.with_borrow_mut(|panics| panics.push(HookPanic { panic, reported }));
}

pub(super) fn report_crash(crash: Crash, exit: ScriptExit, polled: Polled) {
    let message = Outgoing::Crashed {
        crash: crash.clone(),
        exit,
        polled,
    };

    if let Err(error) = server::report_to_page(message) {
        let error = crash.below(WorkerCause::Crashed).er_add(error);
        server::log_error(&error.er_report());
    }
}

#[wasm_bindgen(inline_js = r#"
export function onThrown(report, prefix) {
    let trapped = false;

    self.addEventListener('error', event => {
        if (trapped) return;

        try {
            report(event);
        } catch {
            // A stack overflow or a trap with `panic=unwind` can break the Rust handler.
            trapped = true;
            event.preventDefault();
            const message = event.error?.stack || event.message;
            setTimeout(() => { throw new Error(prefix + message); });
        }
    });
}
"#)]
extern "C" {
    #[wasm_bindgen(catch, js_name = onThrown)]
    fn on_thrown(report: &JsValue, prefix: &str) -> Result<(), JsValue>;
}

#[derive(Er)]
struct ReportThrownErr {
    exception: JsData,
}
fn report_thrown() -> ErResult<(), ReportThrownErr> {
    let callback = Closure::<dyn FnMut(web_sys::ErrorEvent)>::new(|event: web_sys::ErrorEvent| {
        match POLLED.take() {
            Polled::Nothing => {}
            polled @ (Polled::Actor | Polled::Call(_) | Polled::Turn | Polled::End) => {
                report_crash(thrown(event.error()), ScriptExit::Aborted, polled);
            }
        }
    });

    on_thrown(&callback.into_js_value(), WASM_IS_DEAD).er_val(|exception| exception)
}

fn thrown(error: JsValue) -> Crash {
    let thrown = JsData::from(error);
    let panics = PANICS.take().into_iter().map(|entry| entry.panic);
    let mut matches = panics.filter(|panic| {
        panic
            .at
            .as_ref()
            .is_some_and(|at| panic.text == format!("panicked at {at}: {}", thrown.message))
    });

    match (matches.next(), matches.next()) {
        (Some(panic), None) => Crash::Panicked(vec![panic]),
        (_, _) => Crash::Threw(thrown.to_string()),
    }
}

#[derive(Er)]
pub struct AktorServeError;

/// Start the actor in a Web Worker with the page's config and serve calls.
/// An error from `start` skips `end`. The shutdown deadline can interrupt `end` or skip it entirely.
pub fn aktor_serve<S: AktorWebWorkerContract>(
    setup: impl Itself<Itself: WorkerInit<S, impl Sized>>,
) -> impl Future<Output = Result<(), (AktorServeError, String)>> {
    AssertUnwindSafe(serve::<S, _, _>(setup.itself()))
}

async fn serve<S: AktorWebWorkerContract, I: WorkerInit<S, Signature>, Signature>(
    init: I,
) -> Result<(), (AktorServeError, String)> {
    install_panic_hook();
    server::keep_open();

    if cfg!(debug_assertions) {
        warn_about_other_states::<S>();
    }

    let (config, setup) = match configuration::<S, I::Role>().await {
        Ok(config) => config,
        Err(error) => {
            let failure = init_not_run(WireFailure::from_tree(error), || drop(init));
            return Err((AktorServeError, failure.report));
        }
    };

    let stop = Arc::<LocalStop>::default();
    let mut actor = core::pin::pin!(WORKER.scope(stop.clone(), init.start(config, setup)));
    let result = core::future::poll_fn(|cx| {
        POLLED.set(Polled::Actor);
        let result = poll_caught(actor.as_mut(), cx);

        // A guard would clear `POLLED` before `report_thrown` sees the exception.
        let polled = POLLED.replace(Polled::Nothing);
        let result = match result {
            Poll::Ready(Err(payload)) => {
                let crash = Crash::Panicked(panic_report(payload));
                report_crash(crash.clone(), ScriptExit::Aborted, polled);
                Poll::Ready(Err(WireFailure::from_tree(
                    crash.below(WorkerCause::Crashed),
                )))
            }
            Poll::Ready(Ok(result)) => Poll::Ready(result),
            Poll::Pending => Poll::Pending,
        };

        report_stop_panics(&stop);
        PANICS.take();
        result
    })
    .await;

    stop.stop_worker();

    for payload in stop.finish() {
        crate::panic::dispose_secondary(payload);
    }

    match result {
        Ok(()) => Ok(()),
        Err(failure) => Err((AktorServeError, failure.report)),
    }
}

fn warn_about_other_states<S: AktorWebWorkerContract>() {
    let others = registry::other_states::<S>();
    if others.is_empty() {
        return;
    }

    let mut message = format!(
        "This worker only runs `{}`. The binary includes unused functions for other actors and their dependencies.\n\n",
        core::any::type_name::<S>()
    );
    for (state, functions) in others {
        message += &format!("    `{state}` functions: {functions}\n");
    }
    message += "\nGive each worker a Cargo feature and set `SERVED` in each actor's `AktorWebWorkerContract` implementation.\n\n    \
                const SERVED: bool = cfg!(feature = \"the-feature-of-that-worker\");";

    crate::report::print(&message);
}

async fn until_shutdown<F: Future>(
    scope: &DedicatedWorkerGlobalScope,
    init: F,
) -> Result<F::Output, WireFailure> {
    let (send, stopping) = oneshot::channel();
    let mut send = Some(send);
    let stop = WORKER.get();
    let port = Port::new(scope);
    let callback = Closure::own_assert_unwind_safe(move |event: MessageEvent| {
        let failure = match read_frame(&port, &event, Incoming::payload, |_| None) {
            Ok((Incoming::Closing, _)) => return stop.stop_worker(),
            Ok((Incoming::Shutdown { .. }, _)) => {
                stop.stop_worker();
                WireFailure::new(WorkerCause::Closed)
            }
            Ok((input, _)) => WireFailure::new(input.unexpected("Shutdown")),
            Err(error) => WireFailure::from_tree(error),
        };
        let Some(send) = send.take() else { return };

        let _ = send.send(failure);
    });
    let _listener = MessageListener::new(scope.clone(), callback);

    tokio::select! {
        biased;
        stopped = stopping => {
            match stopped.er(WorkerCause::transport) {
                Ok(failure) => Err(failure),
                Err(error) => Err(WireFailure::from_tree(error)),
            }
        },
        value = init => Ok(value),
    }
}

type WorkerStart<S, K> = Result<AktorOpened<S, <K as Start>::Ready>, (<K as Start>::Error, String)>;

#[diagnostic::on_unimplemented(
    message = "the arguments to `start` don't match the worker contract",
    label = "the page sends `{Config}`",
    note = "declare `Config` as the only argument to `start`. You may omit the argument for `type Config = ()`"
)]
pub trait StartArgs<Config> {
    fn with(config: Config) -> Self;
}
impl<Config> StartArgs<Config> for (Config,) {
    fn with(config: Config) -> Self {
        (config,)
    }
}
impl StartArgs<()> for () {
    fn with((): ()) -> Self {}
}

#[diagnostic::on_unimplemented(
    message = "the return type of `start` doesn't match the worker contract for `{S}`",
    label = "check `AktorWebWorkerContract::Start`",
    note = "return the state for `Ready` or `AktorOpened {{ state, opened }}` for `Opened`. Wrap the return value in a `Result` for `Try` or `TryOpened`"
)]
trait InitializeWorker<S, K: Start, Args, Form> {
    async fn initialize(self, args: Args) -> WorkerStart<S, K>;
}
impl<S, F, Args> InitializeWorker<S, AktorWebWorkerStart::Ready, Args, ()> for F
where
    F: LocalStart<Args, Output = S>,
{
    async fn initialize(self, args: Args) -> WorkerStart<S, AktorWebWorkerStart::Ready> {
        let state = self.local_call(args).await;
        Ok(AktorOpened { state, opened: () })
    }
}
impl<S, F, R, Args> InitializeWorker<S, AktorWebWorkerStart::Opened<R>, Args, ()> for F
where
    R: Pak + 'static,
    F: LocalStart<Args, Output = AktorOpened<S, R>>,
{
    async fn initialize(self, args: Args) -> WorkerStart<S, AktorWebWorkerStart::Opened<R>> {
        Ok(self.local_call(args).await)
    }
}
impl<S, F, E, X, Args, Form> InitializeWorker<S, AktorWebWorkerStart::Try<E>, Args, (Form,)> for F
where
    E: Pak + 'static,
    F: LocalStart<Args, Output = Result<S, X>>,
    X: AktorUserError<Form, Err = E> + 'static,
{
    async fn initialize(self, args: Args) -> WorkerStart<S, AktorWebWorkerStart::Try<E>> {
        let state = self.local_call(args).await.into_answer()?;
        Ok(AktorOpened { state, opened: () })
    }
}
impl<S, F, R, E, X, Args, Form>
    InitializeWorker<S, AktorWebWorkerStart::TryOpened<R, E>, Args, (Form,)> for F
where
    R: Pak + 'static,
    E: Pak + 'static,
    F: LocalStart<Args, Output = Result<AktorOpened<S, R>, X>>,
    X: AktorUserError<Form, Err = E> + 'static,
{
    async fn initialize(self, args: Args) -> WorkerStart<S, AktorWebWorkerStart::TryOpened<R, E>> {
        self.local_call(args).await.into_answer()
    }
}

impl<S, A, R, Signature> WorkerInit<S, Signature> for AktorRole<A, R>
where
    S: AktorWebWorkerContract,
    A: WorkerInit<S, Signature, Role = ()>,
    R: 'static,
{
    type Role = R;

    fn start(
        self,
        config: S::Config,
        setup: ServerSetup,
    ) -> impl Future<Output = Result<(), WireFailure>> {
        self.actor.start(config, setup)
    }
}

impl<S, Init, End, Signature> WorkerInit<S, Signature> for AktorServe<Init, End>
where
    S: AktorWebWorkerContract,
    AktorServeWithHooks<S, Init, End>: WorkerInit<S, Signature, Role = ()>,
{
    type Role = ();

    fn start(
        self,
        config: S::Config,
        setup: ServerSetup,
    ) -> impl Future<Output = Result<(), WireFailure>> {
        let setup_with_hooks = self.hooks::<S>(AktorHooks::NONE);
        WorkerInit::<S, Signature>::start(setup_with_hooks, config, setup)
    }
}

impl<S, Init, End, Args, Form, EndMode> WorkerInit<S, (Args, Form, EndMode)>
    for AktorServeWithHooks<S, Init, End>
where
    S: AktorWebWorkerContract,
    Args: StartArgs<S::Config>,
    Init: InitializeWorker<S, S::Start, Args, Form>,
    End: AktorEndCall<S, EndMode> + 'static,
{
    type Role = ();

    async fn start(self, config: S::Config, setup: ServerSetup) -> Result<(), WireFailure> {
        let AktorServe { start, end } = self.setup;
        let AktorHooks {
            intervals,
            before_each,
            after_each,
            turn,
        } = self.hooks;

        if intervals.iter().any(|interval| interval.every.is_zero()) {
            let failure = WireFailure::new(WorkerCause::InvalidSetup(
                crate::AktorSetupError::ZeroInterval,
            ));
            return Err(init_not_run(failure, || {
                drop((start, config, end, intervals, before_each, after_each))
            }));
        }

        let starting = Caught::new(start.initialize(Args::with(config)));
        let initialized = match until_shutdown(&setup.scope, starting).await {
            Ok(Ok(output)) => Ok(output),
            Ok(Err(payload)) => {
                let error = er_new!(WorkerCause::Setup, panic_report(payload));
                Err(WireFailure::from_tree(error))
            }
            Err(error) => Err(error),
        };
        let AktorOpened {
            state,
            opened: ready,
        } = match initialized {
            Err(error) if error.cause == WorkerCause::Closed => {
                drop((end, intervals, before_each, after_each));
                return match server::setup_retired(&setup.scope) {
                    Ok(()) => Ok(()),
                    Err(error) => Err(WireFailure::from_tree(error)),
                };
            }
            Err(error) => {
                return Err(report_start_failure(
                    error,
                    || drop((end, intervals, before_each, after_each)),
                    Outgoing::setup_failed,
                ));
            }
            Ok(Ok(output)) => output,
            Ok(Err((data, report))) => {
                let failure = server::start_error(WireFailure::setup(report), &data);
                return Err(report_start_failure(
                    failure,
                    || drop((data, end, intervals, before_each, after_each)),
                    Outgoing::setup_failed,
                ));
            }
        };

        let payload = match encode(&ready).er(WorkerCause::codec) {
            Ok(sent) => Ok(Payload::from(sent)),
            Err(error) => Err(WireFailure::from_tree(error)),
        };
        drop(ready);

        server::serve_logic(
            state,
            payload,
            end,
            setup,
            CallHooks {
                before_each,
                after_each,
                turn: turn.map(|run| Turn::new(run, |at| Box::pin(sleep_until(at)))),
                intervals: Intervals::Tasks(Vec::new()),
            },
            intervals,
        )
        .await
    }
}

shows! {
    [Init, End] AktorServe<Init, End>;
    [S: 'static, Init, End] AktorServeWithHooks<S, Init, End> (serve => hooks: serve.hooks);
}
