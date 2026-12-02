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

/// Use `Pending` while a failed callback still owns resources. The page receives its
/// report immediately. Move those resources into `finish` and resolve it after release.
pub enum ServeFailure<E, EndError> {
    Returned(E, String),
    Pending {
        error: E,
        report: String,
        finish: LocalFuture<'static, Result<(), (EndError, String)>>,
    },
}

impl<E, EndError> From<(E, String)> for ServeFailure<E, EndError> {
    fn from((error, report): (E, String)) -> Self {
        Self::Returned(error, report)
    }
}

struct CallbackFailure<E> {
    original: (E, ErTree<WorkerError>),
    undelivered_release: Option<WireFailure>,
}

trait WorkerFailure<T, E, EndError, Mode> {
    async fn resolve(self, cause: WorkerCause) -> Result<T, CallbackFailure<E>>;
}

pub struct Returned;
impl<T, E, EndError, X: Into<(E, String)>> WorkerFailure<T, E, EndError, Returned> for X {
    async fn resolve(self, cause: WorkerCause) -> Result<T, CallbackFailure<E>> {
        let (data, report) = self.into();
        Err(CallbackFailure {
            original: (data, WorkerError::new(cause).er_save("report", report)),
            undelivered_release: None,
        })
    }
}

pub struct Pending;
impl<T, E: AktorData, EndError: AktorData> WorkerFailure<T, E, EndError, Pending>
    for ServeFailure<E, EndError>
{
    async fn resolve(self, cause: WorkerCause) -> Result<T, CallbackFailure<E>> {
        let (error, report, finish) = match self {
            Self::Returned(error, report) => {
                return Err(CallbackFailure {
                    original: (error, WorkerError::new(cause).er_save("report", report)),
                    undelivered_release: None,
                });
            }
            Self::Pending {
                error,
                report,
                finish,
            } => (error, report, finish),
        };
        let setup = cause == WorkerCause::Setup;
        let original = WorkerError::<()>::new(cause.clone()).er_save("report", &report);
        let failure = server::lifecycle_error(original.into(), &error);
        let pending = server::pending(if setup {
            Outgoing::SetupPending(failure)
        } else {
            Outgoing::Unconfirmed(failure)
        });

        let mut details = WorkerCause::Cleanup.er_save("callback", &report);
        let pending_failed = pending.is_err();
        details = details.er_add(pending.err());
        let mut undelivered_release = None;
        if let Err((release, detail)) = finish.await {
            let mut failure = server::lifecycle_error(WireFailure::cleanup(detail), &release);
            details = details.er_save("release", &failure.report);

            if let Err(post) = server::pending(Outgoing::ReleaseFailed(failure.clone())) {
                failure.report = crate::report::user_report(
                    WorkerCause::Cleanup
                        .er_save("release", &failure.report)
                        .er_add(post)
                        .er_snapshot(),
                );
                undelivered_release = Some(failure);
            }
        } else if !pending_failed {
            return Err(CallbackFailure {
                original: (error, WorkerError::new(cause).er_save("report", report)),
                undelivered_release: None,
            });
        }

        Err(CallbackFailure {
            original: (error, WorkerError::new(cause).er_add(details)),
            undelivered_release,
        })
    }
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
async fn configuration<C: AktorWorkerContract>(
    options: Options,
) -> ErResult<(C::Config, ServerSetup), ConfigureErr> {
    let setup = ServerSetup::new::<C>(options).er_with(|error| match error {
        server::PrepareServerErr::Options(cause) => ConfigureErr::new(cause.clone()),
        server::PrepareServerErr::Scope | server::PrepareServerErr::Registry => {
            ConfigureErr::new(WorkerCause::Setup)
        }
    })?;
    let scope = &setup.scope;

    let (sender, config) = oneshot::channel();
    let sender = Rc::new(RefCell::new(Some(sender)));
    let callback = Closure::new(move |event: MessageEvent| {
        let Some(sender) = sender.borrow_mut().take() else {
            return;
        };
        let result = (|| {
            let (input, bytes, _) = read_frame(event, Incoming::payload)
                .er_with(|err| ConfigureErr::new(err.cause()))?;
            match input {
                Incoming::Initialize { .. } => {
                    crate::worker::wire::codec(decode_value(&bytes), || {
                        ConfigureErr::new(WorkerCause::Codec)
                    })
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
        scope,
        Outgoing::Configure {
            version: VERSION,
            build: setup.build.clone(),
            options: setup.options.clone(),
        },
    )
    .er_with(|err| ConfigureErr::new(err.cause.clone()))?;
    let configured = config.await.er(|| ConfigureErr::new(WorkerCause::Closed))?;
    let config = configured?;

    Ok((config, setup))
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
        Err(post) => er_new!(WorkerError::<()>::new(failure.error.cause), post)
            .er_save("worker", failure.report)
            .into(),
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
    options: Options,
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
                server::log_error(&crate::report::user_report(error.er_snapshot()));
            }
            previous(panic);
        }));
    });
    let (config, setup) = match configuration::<C>(options)
        .await
        .er_with(|err| WorkerError::new(err.cause.clone()))
    {
        Ok(config) => config,
        Err(error) => {
            return Err(init_not_run(error.into(), || drop(logic)).report);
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
                WireFailure::from(error.er(|| WorkerError::<()>::new(cause)))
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
            let failure = stopped.er(|| WorkerError::<()>::new(
                WorkerCause::Transport
            ))?;
            Err(failure)
        },
        value = init => Ok(value),
    }
}

trait InitializeWorker<T, E, EndError, Mode> {
    async fn initialize(
        self,
        scope: &web_sys::DedicatedWorkerGlobalScope,
    ) -> Result<Result<T, CallbackFailure<E>>, WireFailure>;
}
impl<F, Fut, E, EndError> InitializeWorker<Fut::Output, E, EndError, ()>
    for crate::setup::ReadyInit<F>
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

impl<F, Fut, T, E, EndError, X, M> InitializeWorker<T, E, EndError, M> for F
where
    F: FnOnce() -> Fut,
    Fut: Future<Output = Result<T, X>>,
    X: WorkerFailure<T, E, EndError, M>,
{
    async fn initialize(
        self,
        scope: &web_sys::DedicatedWorkerGlobalScope,
    ) -> Result<Result<T, CallbackFailure<E>>, WireFailure> {
        Ok(match until_shutdown(scope, self()).await? {
            Ok(output) => Ok(output),
            Err(error) => error.resolve(WorkerCause::Setup).await,
        })
    }
}

impl<C, Start, End, Output, EndMode, Before, After, R, M> WorkerInit<C, (EndMode, Output, R, M)>
    for AktorServe<C, crate::AktorStart<Start>, End, Before, After>
where
    C: AktorWorkerContract,
    Before: crate::setup::closures::EachHook<dyn FnMut(&mut C::State, Operation)>,
    After: crate::setup::closures::EachHook<dyn FnMut(&mut C::State, Operation)>,
    Start: InitializeWorker<Output, C::StartError, C::EndError, M>,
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
                server::setup_retired(&setup.scope)
                    .er_with(|error| WorkerError::new(error.cause.clone()))?;
                return Ok(());
            }
            Err(error) => {
                return Err(report_start_failure(
                    error,
                    || drop((end, intervals, before_each, after_each)),
                    |failure| Outgoing::SetupFailed(failure, None),
                ));
            }
            Ok(Ok(output)) => output.receipt(),
            Ok(Err(error)) => {
                let (data, report) = error.original;
                let failure = server::lifecycle_error(report.into(), &data);
                return Err(report_start_failure(
                    failure,
                    || drop((data, end, intervals, before_each, after_each)),
                    |failure| Outgoing::SetupFailed(failure, error.undelivered_release),
                ));
            }
        };

        let payload = match crate::worker::wire::codec(encode_value(&ready), || {
            WorkerError::new(WorkerCause::Codec)
        }) {
            Ok(bytes) => Ok(bytes),
            Err(error) => Err(error.into()),
        };

        server::serve_logic(
            state,
            payload,
            async move |state| match end.finish(state).await {
                Ok(()) => Ok(()),
                Err(error) => {
                    let (data, report) = error.original;
                    let failure = server::EndFailure::post(
                        server::lifecycle_error(report.into(), &data),
                        error.undelivered_release,
                    );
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
impl<C, F, X, M> WorkerEnd<C, (AsyncEnd, M)> for F
where
    C: AktorWorkerContract,
    F: AsyncFnOnce(C::State) -> Result<(), X>,
    X: WorkerFailure<(), C::EndError, C::EndError, M>,
{
    async fn finish(self, state: C::State) -> Result<(), CallbackFailure<C::EndError>> {
        match self(state).await {
            Ok(()) => Ok(()),
            Err(error) => error.resolve(WorkerCause::Cleanup).await,
        }
    }
}

pub struct SyncEnd;
impl<C, F, X, M> WorkerEnd<C, (SyncEnd, M)> for F
where
    C: AktorWorkerContract,
    F: FnOnce(C::State) -> Result<(), X>,
    X: WorkerFailure<(), C::EndError, C::EndError, M>,
{
    async fn finish(self, state: C::State) -> Result<(), CallbackFailure<C::EndError>> {
        match self(state) {
            Ok(()) => Ok(()),
            Err(error) => error.resolve(WorkerCause::Cleanup).await,
        }
    }
}
