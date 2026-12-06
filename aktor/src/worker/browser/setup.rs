use super::*;
use crate::setup::closures::{AktorCleanupCallbackUnit, AktorCleanupSyncUnit, AktorNoCleanup};
use crate::{
    AktorHooks, AktorWorkerContract,
    local::hooks::CallHooks,
    setup::{closures::AktorEndCall, kind::BrowserWebWorker},
};
use core::ops::AsyncFnOnce;
use server::{ServerSetup, WorkerInterval, respond, scope};
use wasm_bindgen::JsCast;

/// The setup that a worker runs. Pass `serve_setup` a function that builds it from the app's config.
pub struct AktorServe<C: AktorWorkerContract, Init, End = (), Before = (), After = ()> {
    pub start: Init,
    /// Return `()` when cleanup always succeeds. A failed cleanup sends its full report to the page.
    pub end: End,
    pub hooks: AktorHooks<C::State, BrowserWebWorker<C>, Before, After>,
}

/// Return the state to serve and the value to send to the page from the same initializer.
pub struct AktorReady<S, P> {
    pub state: S,
    pub ready: P,
}

/// A failed start or end: its typed error, and its report under the worker's cause.
type CallbackFailure<E> = (E, ErTree<WorkerError>);

fn callback_failure<E>(failure: impl Into<(E, String)>, cause: WorkerCause) -> CallbackFailure<E> {
    let (data, report) = failure.into();
    (data, WorkerError::new(cause).er_save("report", report))
}

trait Receipt<C: AktorWorkerContract, Mode> {
    fn receipt(self) -> AktorReady<C::State, C::Ready>;
}
pub struct UnitReceipt;
impl<C: AktorWorkerContract<Ready = ()>> Receipt<C, UnitReceipt> for C::State {
    fn receipt(self) -> AktorReady<C::State, ()> {
        AktorReady {
            state: self,
            ready: (),
        }
    }
}
pub struct Payload;
impl<C: AktorWorkerContract> Receipt<C, Payload> for AktorReady<C::State, C::Ready> {
    fn receipt(self) -> Self {
        self
    }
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
struct ConfigureErr {
    cause: WorkerCause,
}
async fn configuration<C: AktorWorkerContract>() -> ErResult<(C::Config, ServerSetup), ConfigureErr>
{
    let setup_failed = || ConfigureErr::new(WorkerCause::Setup);
    let scope = scope().er(setup_failed)?;
    let registry = crate::worker::registry::Registry::for_worker::<C>().er(setup_failed)?;
    let build = registry.worker_build::<C>();

    let (sender, config) = oneshot::channel();
    let sender = Rc::new(RefCell::new(Some(sender)));
    let callback = Closure::new(move |event: MessageEvent| {
        let Some(sender) = sender.borrow_mut().take() else {
            return;
        };
        let result: ErResult<(crate::worker::Options, C::Config), ConfigureErr> = (|| {
            let (input, bytes, _) = read_frame(event, Incoming::payload)
                .er_with(|err| ConfigureErr::new(err.cause()))?;
            match input {
                Incoming::Initialize { options, .. } => {
                    options
                        .validate()
                        .er_with(|error| ConfigureErr::new(WorkerCause::InvalidSetup(*error)))?;
                    let config = crate::worker::wire::codec(decode_value(&bytes), || {
                        ConfigureErr::new(WorkerCause::Codec)
                    })?;
                    Ok((options, config))
                }
                Incoming::Shutdown { .. } => er_bail!(ConfigureErr::new(WorkerCause::Closed)),
                Incoming::Call { .. } | Incoming::Closing => {
                    er_bail!(ConfigureErr::new(WorkerCause::Protocol))
                }
            }
        })();

        // The initializer may have finished before the control message arrived.
        let _ = sender.send(result);
    });

    scope.set_onmessage(Some(callback.as_ref().unchecked_ref()));

    let _initialize = Initialize {
        scope: scope.clone(),
        _callback: callback,
    };

    respond(
        &scope,
        Outgoing::Configure {
            version: VERSION,
            build: build.clone(),
        },
    )
    .er_with(|err| ConfigureErr::new(err.cause.clone()))?;
    let configured = config.await.er(|| ConfigureErr::new(WorkerCause::Closed))?;
    let (options, config) = configured?;

    Ok((
        config,
        ServerSetup {
            scope,
            options,
            build,
            registry,
        },
    ))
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
            er_new!(WorkerError::<()>::new(failure.error.cause), post)
                .er_save("worker", failure.report),
        ),
    }
}

/// A worker initializer that accepts the configuration sent by the page.
pub trait SetupFn<Config>: FnOnce(Config) -> Self::Init {
    type Init;
}
impl<Config, F, Init> SetupFn<Config> for F
where
    F: FnOnce(Config) -> Init,
{
    type Init = Init;
}

/// Starts the worker for the initializer signature declared by its contract.
pub trait WorkerInit<C: AktorWorkerContract, Signature> {
    fn start(self, setup: ServerSetup) -> impl Future<Output = Result<(), WireFailure>>;
}

/// Build an [`AktorServe`] from the page's config and serve until cleanup finishes.
/// The bootstrap gets the final result. Startup and cleanup errors travel back to the
/// page with the contract's error data.
pub async fn serve_setup<C: AktorWorkerContract>(
    logic: impl SetupFn<C::Config, Init: WorkerInit<C, impl Sized>>,
) -> Result<(), String> {
    static HOOK: std::sync::Once = std::sync::Once::new();
    HOOK.call_once(|| {
        let previous = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |panic| {
            if let Err(error) = server::report_to_page(Outgoing::Panic {
                report: panic.to_string(),
                exit: if cfg!(panic = "abort") {
                    ScriptExit::Aborted
                } else {
                    ScriptExit::Running
                },
            }) {
                let error = error.er_save("worker panic", panic.to_string());
                server::log_error(&error.er_report());
            }
            previous(panic);
        }));
    });
    let (config, setup) = match configuration::<C>()
        .await
        .er_with(|err| WorkerError::new(err.cause.clone()))
    {
        Ok(config) => config,
        Err(error) => {
            return Err(init_not_run(WireFailure::from_tree(error), || drop(logic)).report);
        }
    };

    match logic(config).start(setup).await {
        Ok(()) => Ok(()),
        Err(failure) => Err(failure.report),
    }
}

async fn until_shutdown<F: Future>(
    scope: &web_sys::DedicatedWorkerGlobalScope,
    init: F,
) -> Result<F::Output, WireFailure> {
    let (send, stopping) = oneshot::channel();
    let mut send = Some(send);
    let callback = Closure::new(move |event: MessageEvent| {
        let Some(send) = send.take() else { return };
        let failure = match read_frame(event, Incoming::payload) {
            Ok((Incoming::Shutdown { .. }, _, _)) => WireFailure::new(WorkerCause::Closed),
            Ok(_) => WireFailure::new(WorkerCause::Protocol),
            Err(error) => {
                let cause = error.top.cause();
                WireFailure::from_tree(error.er(|| WorkerError::<()>::new(cause)))
            }
        };
        // The initializer may have completed while the page was posting shutdown.
        let _ = send.send(failure);
    });
    scope.set_onmessage(Some(callback.as_ref().unchecked_ref()));
    let _listener = Initialize {
        scope: scope.clone(),
        _callback: callback,
    };

    tokio::select! {
        biased;
        stopped = stopping => {
            let failure = match stopped.er(|| WorkerError::new(WorkerCause::Transport)) {
                Ok(failure) => failure,
                Err(error) => return Err(WireFailure::from_tree(error)),
            };
            Err(failure)
        },
        value = init => Ok(value),
    }
}

trait InitializeWorker<T, E, Mode> {
    async fn initialize(
        self,
        scope: &web_sys::DedicatedWorkerGlobalScope,
    ) -> Result<Result<T, CallbackFailure<E>>, WireFailure>;
}
impl<F, Fut, E> InitializeWorker<Fut::Output, E, ()> for crate::setup::ReadyInit<F>
where
    F: FnOnce() -> Fut,
    Fut: Future,
{
    async fn initialize(
        self,
        scope: &web_sys::DedicatedWorkerGlobalScope,
    ) -> Result<Result<Fut::Output, CallbackFailure<E>>, WireFailure> {
        Ok(Ok(until_shutdown(scope, (self.0)()).await?))
    }
}

pub struct Fallible;
impl<F, Fut, T, E, X> InitializeWorker<T, E, Fallible> for F
where
    F: FnOnce() -> Fut,
    Fut: Future<Output = Result<T, X>>,
    X: Into<(E, String)>,
{
    async fn initialize(
        self,
        scope: &web_sys::DedicatedWorkerGlobalScope,
    ) -> Result<Result<T, CallbackFailure<E>>, WireFailure> {
        Ok(match until_shutdown(scope, self()).await? {
            Ok(output) => Ok(output),
            Err(error) => Err(callback_failure(error, WorkerCause::Setup)),
        })
    }
}

impl<C, Start, End, Output, EndMode, Before, After, R, M> WorkerInit<C, (EndMode, Output, R, M)>
    for AktorServe<C, crate::AktorStart<Start>, End, Before, After>
where
    C: AktorWorkerContract,
    Before: crate::setup::closures::EachHook<dyn FnMut(&mut C::State, Operation)>,
    After: crate::setup::closures::EachHook<dyn FnMut(&mut C::State, Operation)>,
    Start: InitializeWorker<Output, C::StartError, M>,
    Output: Receipt<C, R>,
    End: WorkerEnd<C, EndMode> + 'static,
{
    async fn start(self, setup: ServerSetup) -> Result<(), WireFailure> {
        let AktorServe { start, end, hooks } = self;
        let AktorHooks {
            intervals,
            before_each,
            after_each,
        } = hooks;

        if intervals.iter().any(|interval| interval.every.is_zero()) {
            let failure = WireFailure::new(WorkerCause::InvalidSetup(
                crate::AktorSetupError::ZeroInterval,
            ));
            return Err(init_not_run(failure, || {
                drop((start, end, intervals, before_each, after_each))
            }));
        }

        let AktorReady { state, ready } = match start.0.initialize(&setup.scope).await {
            Err(error) if error.error.cause == WorkerCause::Closed => {
                drop((end, intervals, before_each, after_each));
                return match server::setup_retired(&setup.scope) {
                    Ok(()) => Ok(()),
                    Err(error) => Err(server::response_failure(error)),
                };
            }
            Err(error) => {
                return Err(report_start_failure(
                    error,
                    || drop((end, intervals, before_each, after_each)),
                    Outgoing::SetupFailed,
                ));
            }
            Ok(Ok(output)) => output.receipt(),
            Ok(Err((data, report))) => {
                let failure = server::lifecycle_error(WireFailure::from_tree(report), &data);
                return Err(report_start_failure(
                    failure,
                    || drop((data, end, intervals, before_each, after_each)),
                    Outgoing::SetupFailed,
                ));
            }
        };

        let payload = match crate::worker::wire::codec(encode_value(&ready), || {
            WorkerError::new(WorkerCause::Codec)
        }) {
            Ok(bytes) => Ok(bytes),
            Err(error) => Err(WireFailure::from_tree(error)),
        };

        server::serve_logic(
            state,
            payload,
            async move |state| match end.finish(state).await {
                Ok(()) => Ok(()),
                Err((data, report)) => {
                    let failure = server::EndFailure::post(server::lifecycle_error(
                        WireFailure::from_tree(report),
                        &data,
                    ));
                    drop(data);
                    Err(failure)
                }
            },
            setup,
            CallHooks {
                before_each: before_each.boxed(),
                after_each: after_each.boxed(),
                intervals: Vec::new(),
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

trait WorkerEnd<C: AktorWorkerContract, Mode> {
    async fn finish(self, state: C::State) -> Result<(), CallbackFailure<C::EndError>>;
}

trait InfallibleEnd {}
impl InfallibleEnd for AktorNoCleanup {}
impl InfallibleEnd for AktorCleanupCallbackUnit {}
impl InfallibleEnd for AktorCleanupSyncUnit {}

impl<C, F, M: InfallibleEnd> WorkerEnd<C, (M,)> for F
where
    C: AktorWorkerContract,
    F: AktorEndCall<C::State, M, Error = core::convert::Infallible>,
{
    async fn finish(self, state: C::State) -> Result<(), CallbackFailure<C::EndError>> {
        match self.run_typed(state).await {
            Ok(()) => Ok(()),
            Err((never, _)) => match never {},
        }
    }
}

pub struct AsyncEnd;
impl<C, F, X> WorkerEnd<C, AsyncEnd> for F
where
    C: AktorWorkerContract,
    F: AsyncFnOnce(C::State) -> Result<(), X>,
    X: Into<(C::EndError, String)>,
{
    async fn finish(self, state: C::State) -> Result<(), CallbackFailure<C::EndError>> {
        match self(state).await {
            Ok(()) => Ok(()),
            Err(error) => Err(callback_failure(error, WorkerCause::Cleanup)),
        }
    }
}

pub struct SyncEnd;
impl<C, F, X> WorkerEnd<C, SyncEnd> for F
where
    C: AktorWorkerContract,
    F: FnOnce(C::State) -> Result<(), X>,
    X: Into<(C::EndError, String)>,
{
    async fn finish(self, state: C::State) -> Result<(), CallbackFailure<C::EndError>> {
        match self(state) {
            Ok(()) => Ok(()),
            Err(error) => Err(callback_failure(error, WorkerCause::Cleanup)),
        }
    }
}
