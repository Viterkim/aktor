use super::*;
use crate::{
    AktorHooks, AktorJobOutput, AktorOpened, AktorRole, AktorWebWorkerContract,
    AktorWebWorkerStart,
    group::shutdown::sleep_until,
    local::hooks::{CallHooks, Turn},
    panic::{Caught, panic_report, poll_caught},
    report::Panicked,
    setup::{
        AktorUserError, arguments::LocalStart, closures::AktorEndCall, kind::BrowserWebWorker,
    },
    stopping::{LocalStop, WORKER},
};
use core::task::Poll;
use server::{Heard, PANICS, POLLED, ServerSetup, WorkerInterval, respond, scope, tell_caught};
use std::panic::AssertUnwindSafe;
use wasm_bindgen::{JsCast, prelude::*};

pub struct AktorServe<Init, End = ()> {
    /// Gets the page's `Config`, and the contract's `Start` says what it gives back.
    pub start: Init,
    /// You can return `()` when cleanup always succeeds. On failure you get the full report on the page.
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

struct Initialize {
    scope: web_sys::DedicatedWorkerGlobalScope,
    _callback: Closure<dyn FnMut(MessageEvent)>,
}
impl Drop for Initialize {
    fn drop(&mut self) {
        self.scope.set_onmessage(None);
    }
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
                "`SERVED` is false in its `impl AktorWebWorkerContract`, so this file has none of its \
                 functions. Build the worker with the Cargo feature it asks for there",
            )
        );
    }

    let registry = AktorRegistry::for_actor::<S, Role>()?;
    let build = registry.worker_build::<S>();

    let config = receive_config(&scope, build).await?;

    Ok((config, ServerSetup { scope, registry }))
}

async fn receive_config<Config: Pak + 'static>(
    scope: &web_sys::DedicatedWorkerGlobalScope,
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

    scope.set_onmessage(Some(callback.as_ref().unchecked_ref()));

    let _initialize = Initialize {
        scope: scope.clone(),
        _callback: callback,
    };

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
            er_new!(failure.cause, post).er_save("what it wanted to report", failure.report),
        ),
    }
}

#[diagnostic::on_unimplemented(
    message = "`aktor_serve` can't start `{S}` with this",
    label = "expected `AktorServe {{ start, end }}`, or that in an `AktorRole`"
)]
pub trait WorkerInit<S: AktorWebWorkerContract, Signature> {
    type Role: 'static;

    fn start(
        self,
        config: S::Config,
        setup: ServerSetup,
    ) -> impl Future<Output = Result<(), WireFailure>>;
}

/// `impl WorkerInit<S, impl Sized>` isn't allowed in an argument, behind an associated type it is.
/// Without it you'd have to write `aktor_serve::<Store, _>`.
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
        let ours = match POLLED.get() {
            Polled::Nothing => false,
            Polled::Actor | Polled::Call(_) | Polled::Turn | Polled::End => true,
        };

        if cfg!(panic = "abort") {
            report_crash(
                Crash::Panicked(vec![panic]),
                ScriptExit::Aborted,
                POLLED.take(),
            );
        } else if ours {
            // Somebody can still catch it on its way out, and `end` has to run when nobody does.
            remember(panic, false);
        } else {
            remember(panic.clone(), true);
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

fn remember(panic: Panicked, told: bool) {
    PANICS.with_borrow_mut(|panics| panics.push(Heard { panic, told }));
}

pub(super) fn report_crash(crash: Crash, exit: ScriptExit, polled: Polled) {
    let told = Outgoing::Crashed {
        crash: crash.clone(),
        exit,
        polled,
    };

    if let Err(error) = server::report_to_page(told) {
        let error = crash.below(WorkerCause::Crashed).er_add(error);
        server::log_error(&error.er_report());
    }
}

#[wasm_bindgen(inline_js = r#"
export function onThrown(tell, dead) {
    let gone = false;

    self.addEventListener('error', event => {
        if (gone) return;

        try {
            tell(event);
        } catch {
            // After a stack overflow, and after every trap with `panic=unwind`, nothing in this Wasm runs anymore.
            // So the page has to hear it from us, in the only way that needs no Rust.
            gone = true;
            event.preventDefault();
            const said = event.error?.stack || event.message;
            setTimeout(() => { throw new Error(dead + said); });
        }
    });
}
"#)]
extern "C" {
    #[wasm_bindgen(catch, js_name = onThrown)]
    fn on_thrown(tell: &JsValue, dead: &str) -> Result<(), JsValue>;
}

#[derive(Er)]
struct ReportThrownErr {
    exception: JsData,
}
/// An exception that JS throws right inside `start`, a call, an interval or `end` kills the worker like a panic,
/// but no panic hook hears about it.
fn report_thrown() -> ErResult<(), ReportThrownErr> {
    let thrown = Closure::<dyn FnMut(web_sys::ErrorEvent)>::new(|event: web_sys::ErrorEvent| {
        match POLLED.take() {
            Polled::Nothing => {}
            polled @ (Polled::Actor | Polled::Call(_) | Polled::Turn | Polled::End) => {
                report_crash(thrown(event.error()), ScriptExit::Aborted, polled);
            }
        }
    });

    on_thrown(&thrown.into_js_value(), WASM_IS_DEAD).er_val(|exception| exception)
}

/// A panic that went through JS comes as an exception with only its text. The hook heard that one.
fn thrown(error: JsValue) -> Crash {
    let thrown = JsData::from(error);
    let heard = PANICS.take();
    let mut same = heard.into_iter().map(|heard| heard.panic).filter(|panic| {
        let place = panic.at.as_ref();
        place.is_some_and(|at| panic.text == format!("panicked at {at}: {}", thrown.message))
    });

    match (same.next(), same.next()) {
        (Some(panic), None) => Crash::Panicked(vec![panic]),
        (_, _) => Crash::Threw(thrown.to_string()),
    }
}

#[derive(Er)]
pub struct AktorServeError;

/// Runs in the worker. It takes the config from the page, starts your state, answers the page's calls
/// and returns after `end`.
pub fn aktor_serve<S: AktorWebWorkerContract>(
    setup: impl Itself<Itself: WorkerInit<S, impl Sized>>,
) -> impl Future<Output = Result<(), (AktorServeError, String)>> {
    // wasm-bindgen wants an exported function to be UnwindSafe, and after a panic nobody has anything of this.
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

        // A guard would clear it for an exception too, and then `report_thrown` can't tell that it was ours.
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

        tell_caught(&stop);
        // Whatever is left in there got caught by somebody else.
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
    let others = registry::carried_along::<S>();
    if others.is_empty() {
        return;
    }

    let mut message = format!(
        "This worker only runs `{}`. Its file also carries functions it never calls, with everything they use:\n\n",
        core::any::type_name::<S>()
    );
    for (state, functions) in others {
        message += &format!("    {functions} of `{state}`\n");
    }
    message += "\nGive each worker a Cargo feature and put this in the `impl AktorWebWorkerContract` of the others:\n\n    \
                const SERVED: bool = cfg!(feature = \"the-feature-of-that-worker\");";

    crate::report::print(&message);
}

fn listen_for_shutdown(
    scope: &web_sys::DedicatedWorkerGlobalScope,
) -> (Initialize, oneshot::Receiver<WireFailure>) {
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
    scope.set_onmessage(Some(callback.as_ref().unchecked_ref()));
    let listener = Initialize {
        scope: scope.clone(),
        _callback: callback,
    };

    (listener, stopping)
}

async fn until_shutdown<F: Future>(
    scope: &web_sys::DedicatedWorkerGlobalScope,
    init: F,
) -> Result<F::Output, WireFailure> {
    let (_listener, stopping) = listen_for_shutdown(scope);

    tokio::select! {
        biased;
        stopped = stopping => {
            let failure = match stopped.er(WorkerCause::transport) {
                Ok(failure) => failure,
                Err(error) => return Err(WireFailure::from_tree(error)),
            };
            Err(failure)
        },
        value = init => Ok(value),
    }
}

type WorkerStart<S, K> = Result<AktorOpened<S, <K as Start>::Ready>, (<K as Start>::Error, String)>;

#[diagnostic::on_unimplemented(
    message = "this `start` doesn't take the contract's `Config`",
    label = "the page sends it `{Config}`",
    note = "it gets the `Config` as its only argument, or nothing with `type Config = ()`"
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
    message = "this `start` doesn't fit the contract of `{S}`",
    label = "gives back something else than its `type Start` says",
    note = "`Ready` is the state, `Try` a `Result` with the state, `Opened` and `TryOpened` have an `AktorOpened {{ state, opened }}` there"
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
    X: AktorUserError<Form, Err = E>,
{
    async fn initialize(self, args: Args) -> WorkerStart<S, AktorWebWorkerStart::Try<E>> {
        let state = self.local_call(args).await.into_job()?;
        Ok(AktorOpened { state, opened: () })
    }
}
impl<S, F, R, E, X, Args, Form>
    InitializeWorker<S, AktorWebWorkerStart::TryOpened<R, E>, Args, (Form,)> for F
where
    R: Pak + 'static,
    E: Pak + 'static,
    F: LocalStart<Args, Output = Result<AktorOpened<S, R>, X>>,
    X: AktorUserError<Form, Err = E>,
{
    async fn initialize(self, args: Args) -> WorkerStart<S, AktorWebWorkerStart::TryOpened<R, E>> {
        self.local_call(args).await.into_job()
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
                intervals: crate::local::hooks::Intervals::Tasks(Vec::new()),
            },
            intervals
                .into_iter()
                .map(|interval| WorkerInterval {
                    every: interval.every,
                    run: interval.run,
                })
                .collect(),
        )
        .await
    }
}

shows! {
    [Init, End] AktorServe<Init, End>;
    [S: 'static, Init, End] AktorServeWithHooks<S, Init, End> (serve => hooks: serve.hooks);
}
