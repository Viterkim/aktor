use super::*;
use crate::{
    AktorHooks, AktorJobOutput, AktorReady, AktorStart, AktorWorkerContract,
    local::hooks::CallHooks,
    setup::{
        AktorAppError, OpenedInit, ReadyInit, TryInit, closures::AktorEndCall,
        kind::BrowserWebWorker,
    },
    stopping::{LocalStop, WORKER},
};
use server::{ServerSetup, WorkerInterval, respond, scope};
use wasm_bindgen::JsCast;

pub struct AktorServe<Init, End = ()> {
    pub start: Init,
    /// You can return `()` when cleanup always succeeds. On failure you get the full report on the page.
    pub end: End,
}
impl<Init, End> AktorServe<Init, End> {
    pub fn hooks<C: AktorWorkerContract, Before, After>(
        self,
        hooks: AktorHooks<C::State, BrowserWebWorker<C>, Before, After>,
    ) -> AktorServeWithHooks<C, Init, End, Before, After> {
        AktorServeWithHooks { setup: self, hooks }
    }
}

pub struct AktorServeWithHooks<C: AktorWorkerContract, Init, End, Before = (), After = ()> {
    setup: AktorServe<Init, End>,
    hooks: AktorHooks<C::State, BrowserWebWorker<C>, Before, After>,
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
    let registry = Registry::for_worker::<C>().er(setup_failed)?;
    let build = registry.worker_build::<C>();

    let (options, config) = receive_config(&scope, build).await?;

    Ok((
        config,
        ServerSetup {
            scope,
            options,
            registry,
        },
    ))
}

async fn receive_config<Config: Pak + 'static>(
    scope: &web_sys::DedicatedWorkerGlobalScope,
    build: WorkerBuild,
) -> ErResult<(AktorWorkerOptions, Config), ConfigureErr> {
    let (sender, config) = oneshot::channel();
    let mut sender = Some(sender);
    let callback = Closure::new(move |event: MessageEvent| {
        let Some(sender) = sender.take() else {
            return;
        };
        let result: ErResult<(AktorWorkerOptions, Config), ConfigureErr> = (|| {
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
    )
    .er_with(|err| ConfigureErr::new(err.cause.clone()))?;
    config.await.er(|| ConfigureErr::new(WorkerCause::Closed))?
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

pub trait SetupFn<Config>: FnOnce(Config) -> Self::Init {
    type Init;
}
impl<Config, F, Init> SetupFn<Config> for F
where
    F: FnOnce(Config) -> Init,
{
    type Init = Init;
}

pub trait WorkerInit<C: AktorWorkerContract, Signature> {
    fn start(self, setup: ServerSetup) -> impl Future<Output = Result<(), WireFailure>>;
}

fn install_panic_hook() {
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
}

#[derive(Er)]
pub struct AktorServeError;

/// Pass a function that builds an [`AktorServe`] from the page's config and await the worker's cleanup.
pub async fn aktor_serve<C: AktorWorkerContract>(
    logic: impl SetupFn<C::Config, Init: WorkerInit<C, impl Sized>>,
) -> Result<(), (AktorServeError, String)> {
    install_panic_hook();

    let (config, setup) = match configuration::<C>()
        .await
        .er_with(|err| WorkerError::new(err.cause.clone()))
    {
        Ok(config) => config,
        Err(error) => {
            let failure = init_not_run(WireFailure::from_tree(error), || drop(logic));
            return Err((AktorServeError, failure.report));
        }
    };

    let stop = Arc::<LocalStop>::default();
    let serve = async move { logic(config).start(setup).await };
    let result = WORKER.scope(stop.clone(), serve).await;

    stop.stop_worker();

    for payload in stop.finish() {
        crate::panic::dispose_secondary(payload);
    }

    match result {
        Ok(()) => Ok(()),
        Err(failure) => Err((AktorServeError, failure.report)),
    }
}

fn listen_for_shutdown(
    scope: &web_sys::DedicatedWorkerGlobalScope,
) -> (Initialize, oneshot::Receiver<WireFailure>) {
    let (send, stopping) = oneshot::channel();
    let mut send = Some(send);
    let stop = WORKER.get();
    let callback = Closure::new(move |event: MessageEvent| {
        let failure = match read_frame(event, Incoming::payload) {
            Ok((Incoming::Closing, _, _)) => return stop.stop_worker(),
            Ok((Incoming::Shutdown { .. }, _, _)) => {
                stop.stop_worker();
                WireFailure::new(WorkerCause::Closed)
            }
            Ok(_) => WireFailure::new(WorkerCause::Protocol),
            Err(error) => {
                let cause = error.top.cause();
                WireFailure::from_tree(error.er(|| WorkerError::<()>::new(cause)))
            }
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
            let failure = match stopped.er(|| WorkerError::new(WorkerCause::Transport)) {
                Ok(failure) => failure,
                Err(error) => return Err(WireFailure::from_tree(error)),
            };
            Err(failure)
        },
        value = init => Ok(value),
    }
}

type WorkerStart<C> = Result<
    AktorReady<<C as AktorWorkerContract>::State, <C as AktorWorkerContract>::Ready>,
    (<C as AktorWorkerContract>::StartError, String),
>;

trait InitializeWorker<C: AktorWorkerContract, Mode> {
    async fn initialize(self) -> WorkerStart<C>;
}
impl<C, F> InitializeWorker<C, ()> for AktorStart<ReadyInit<F>>
where
    C: AktorWorkerContract<Ready = ()>,
    F: AsyncFnOnce() -> C::State,
{
    async fn initialize(self) -> WorkerStart<C> {
        let ReadyInit(start) = self.0;
        let state = start().await;
        Ok(AktorReady { state, ready: () })
    }
}
impl<C, F> InitializeWorker<C, ()> for OpenedInit<ReadyInit<F>, ()>
where
    C: AktorWorkerContract,
    F: AsyncFnOnce() -> AktorReady<C::State, C::Ready>,
{
    async fn initialize(self) -> WorkerStart<C> {
        let ReadyInit(start) = self.0;
        Ok(start().await)
    }
}

impl<C, F, X, Form> InitializeWorker<C, (Form,)> for AktorStart<TryInit<F>>
where
    C: AktorWorkerContract<Ready = ()>,
    F: AsyncFnOnce() -> Result<C::State, X>,
    X: AktorAppError<Form, Err = C::StartError>,
{
    async fn initialize(self) -> WorkerStart<C> {
        let TryInit(start) = self.0;
        let state = start().await.into_job()?;
        Ok(AktorReady { state, ready: () })
    }
}
impl<C, F, X, Form> InitializeWorker<C, (Form,)> for OpenedInit<TryInit<F>, ()>
where
    C: AktorWorkerContract,
    F: AsyncFnOnce() -> Result<AktorReady<C::State, C::Ready>, X>,
    X: AktorAppError<Form, Err = C::StartError>,
{
    async fn initialize(self) -> WorkerStart<C> {
        let TryInit(start) = self.0;
        start().await.into_job()
    }
}

impl<C, Start, End, Signature> WorkerInit<C, Signature> for AktorServe<Start, End>
where
    C: AktorWorkerContract,
    AktorServeWithHooks<C, Start, End>: WorkerInit<C, Signature>,
{
    fn start(self, setup: ServerSetup) -> impl Future<Output = Result<(), WireFailure>> {
        self.hooks::<C, _, _>(AktorHooks::NONE).start(setup)
    }
}

impl<C, Start, End, EndMode, Before, After, M> WorkerInit<C, (EndMode, M)>
    for AktorServeWithHooks<C, Start, End, Before, After>
where
    C: AktorWorkerContract,
    Before: crate::setup::closures::EachHook<dyn FnMut(&mut C::State, AktorOperation)>,
    After: crate::setup::closures::EachHook<dyn FnMut(&mut C::State, AktorOperation)>,
    Start: InitializeWorker<C, M>,
    End: AktorEndCall<C::State, EndMode> + 'static,
{
    async fn start(self, setup: ServerSetup) -> Result<(), WireFailure> {
        let AktorServe { start, end } = self.setup;
        let AktorHooks {
            intervals,
            before_each,
            after_each,
        } = self.hooks;

        if intervals.iter().any(|interval| interval.every.is_zero()) {
            let failure = WireFailure::new(WorkerCause::InvalidSetup(
                crate::AktorSetupError::ZeroInterval,
            ));
            return Err(init_not_run(failure, || {
                drop((start, end, intervals, before_each, after_each))
            }));
        }

        let initialized = until_shutdown(&setup.scope, start.initialize()).await;
        let AktorReady { state, ready } = match initialized {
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
            Ok(Ok(output)) => output,
            Ok(Err((data, report))) => {
                let failure = server::start_error(WireFailure::setup(report), &data);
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
        drop(ready);

        server::serve_logic(
            state,
            payload,
            end,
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
