use super::*;
use crate::browser::page::startup_json;
use aktor::{AktorWorker, AktorWorkerOptions, dispatch::DataCodec};
use deser::Serialize;
use futures_util::FutureExt;
use std::{cell::RefCell, future::Future, pin::Pin, rc::Rc};

thread_local! { static CLOSING: RefCell<Option<aktor::AktorMain<AktorWorker<GroupWorker>>>> = const { RefCell::new(None) }; }

#[wasm_bindgen(inline_js = r#"
export function release_gate() {
    globalThis.aktorGateRelease();
}

export function init_dropped() {
    return globalThis.trackedWorkers.at(-1).lifecycleEvents.includes('init_drop');
}

export function worker_event(name) {
    return globalThis.trackedWorkers.at(-1).waitForLifecycleEvent(name);
}

export function fail_transport() {
    globalThis.trackedWorkers.at(-1).dispatchEvent(new ErrorEvent('error', { message: 'transport probe' }));
}

export function transport_released() {
    const worker = globalThis.trackedWorkers.at(-1);
    return worker.onmessage === null && worker.onerror === null;
}

export function shutdown_started() {
    const worker = globalThis.trackedWorkers.at(-1);
    return worker.terminated === true || worker.shutdownRequests > 0;
}

export function release_worker() {
    globalThis.trackedWorkers.at(-1).postMessage('release');
}

let originalPost;
export function break_post() {
    originalPost = Worker.prototype.postMessage;
    Worker.prototype.postMessage = function(buffer) {
        originalPost.call(this, buffer, [buffer, buffer]);
    };
}

export function restore_post() {
    Worker.prototype.postMessage = originalPost;
}
"#)]
extern "C" {
    fn release_gate();
    fn init_dropped() -> bool;
    pub fn worker_event(name: &str) -> js_sys::Promise;
    pub fn fail_transport();
    fn release_worker();
    fn transport_released() -> bool;
    pub fn shutdown_started() -> bool;
    fn break_post();
    fn restore_post();
}

#[derive(Er)]
pub struct WorkerEventErr {
    pub name: &'static str,
    pub thrown: JsThrown,
}
pub async fn wait_for_worker_event(name: &'static str) -> ErResult<(), WorkerEventErr> {
    wasm_bindgen_futures::JsFuture::from(worker_event(name))
        .await
        .er_val(|thrown| (name, thrown))?;

    Ok(())
}

// Nothing starts before the first poll.
pub fn begin<F: Future>(starting: F) -> Pin<Box<F>> {
    let mut starting = Box::pin(starting);
    assert!(starting.as_mut().now_or_never().is_none());
    starting
}

async fn empty_app() -> aktor::AktorMain<()> {
    aktor::aktor_main(aktor::AktorMainSetup {
        start: async |_| {},
        grace: Duration::from_secs(1),
        on_close: |_| {},
    })
    .await
    .unwrap()
}

async fn run_worker<C: AktorWorkerContract<Ready = ()>>(
    parent: &impl aktor::AktorApp,
    worker: aktor::AktorWorkerNew<C>,
    grace: Duration,
    on_close: impl FnOnce(aktor::AktorShutdownReport) + 'static,
) -> Result<
    aktor::AktorRunner<aktor::AktorRunnerHandle<AktorWorker<C>>>,
    (aktor::AktorStartError<C::StartError>, String),
> {
    aktor::aktor_runner(
        parent,
        aktor::AktorRunnerSetup {
            start: async |runner| runner.start(worker, ()).await,
            grace,
            on_close,
        },
    )
    .await
}

struct ClosingInput;
impl Pak for ClosingInput {
    fn encode_data(&self, writer: &mut Writer) -> Result<(), PakError> {
        let worker = CLOSING.with(|worker| worker.borrow_mut().take()).unwrap();
        worker.close_now();
        writer.write(&7u32)
    }

    fn decode_data(reader: &mut Reader<'_>) -> Result<Self, PakError> {
        let _: u32 = reader.read()?;
        Ok(Self)
    }
}

#[wasm_bindgen]
pub async fn serialization_shutdown_check(url: String) -> Result<bool, JsValue> {
    Ok(serialization_shutdown(&url).await.er_report()?)
}

#[derive(Er)]
pub struct SerializationShutdownErr {
    pub msg: &'static str,
}
async fn serialization_shutdown(url: &str) -> ErResult<bool, SerializationShutdownErr> {
    use aktor::{AktorOperation, dispatch::Transport};

    let actors = crate::open_worker(
        crate::worker_setup::<GroupWorker>("serialization shutdown", url, (), options()),
        Duration::from_secs(5),
        |_| {},
    )
    .await
    .er("start serialization shutdown")?;
    let worker = actors.clone();

    assert_eq!(worker.outstanding(), (0, 0));
    CLOSING.with(|stored| *stored.borrow_mut() = Some(actors.clone()));

    let mut request = <&AktorWorker<GroupWorker> as Transport<
        u32,
        ClosingInput,
        Result<u32, InvalidMode>,
        (),
        DataCodec,
    >>::request(
        &worker,
        AktorOperation {
            name: operation::NAME,
            caller: std::panic::Location::caller(),
        },
        ClosingInput,
    );

    assert!((&mut request).now_or_never().is_none());
    if worker.outstanding().0 != 0 {
        assert_eq!(request.await, Ok(7));
    }

    actors
        .wait_until_closed()
        .await
        .into_result()
        .er("close during serialization")?;
    assert_eq!(worker.outstanding(), (0, 0));
    let report = actors.close_now().await;
    assert!(!report.failed());

    let actors = crate::open_worker(
        crate::worker_setup::<GroupWorker>("posting failure", url, (), options()),
        Duration::from_secs(5),
        |_| {},
    )
    .await
    .er("start posting failure")?;
    let worker = actors.clone();

    break_post();
    let reply = operation(&worker, 0).push();
    restore_post();
    assert!(reply.now_or_never().is_none());
    assert!(actors.wait_until_closed().await.failed());

    let actors = crate::open_worker(
        crate::worker_setup::<GroupWorker>("explicit termination", url, (), options()),
        Duration::from_secs(5),
        |_| {},
    )
    .await
    .er("start explicit termination")?;
    fail_transport();

    let report = actors.wait_until_closed().await;
    assert!(report.failed(), "{report}");

    Ok(true)
}

#[wasm_bindgen]
pub async fn closure_check(
    url: String,
    bytes: bool,
    cleanup: bool,
    crash: bool,
) -> Result<bool, JsValue> {
    Ok(gated_closure(&url, bytes, cleanup, crash)
        .await
        .er_report()?)
}

#[derive(Er)]
pub enum GatedClosureErr {
    AdmissionTerminated,
    UnexpectedClose {
        bytes: bool,
        cleanup: bool,
        crash: bool,
    },
}
async fn gated_closure(
    url: &str,
    bytes: bool,
    cleanup: bool,
    crash: bool,
) -> ErResult<bool, GatedClosureErr> {
    let gated = crate::worker_setup::<GroupWorker>(
        "gated",
        url,
        (),
        AktorWorkerOptions {
            max_outstanding_calls: if bytes { 2 } else { 1 },
            max_outstanding_bytes: if bytes {
                1
            } else {
                options().max_outstanding_bytes
            },
        },
    );
    let actors = crate::open_worker(gated, Duration::from_secs(2), |_| {})
        .await
        .unwrap();
    let worker = actors.clone();

    let mode = if cleanup {
        7
    } else if crash {
        5
    } else {
        4
    };
    let mut reply = operation(&worker, mode).into_future();

    if cleanup {
        assert_eq!((&mut reply).await, Ok(7));
    } else {
        assert!((&mut reply).now_or_never().is_none());
        while !worker.executing() {
            gloo_timers::future::TimeoutFuture::new(0).await;
        }
    }

    let mut blocked = Box::pin(operation(&worker, 9).into_future());

    if !cleanup {
        assert!(blocked.as_mut().now_or_never().is_none());
    }

    let closing = actors.wait_until_closed();

    let stopping = actors.close_now();
    if cleanup {
        while !shutdown_started() {
            gloo_timers::future::TimeoutFuture::new(0).await;
        }
    }
    assert!(blocked.as_mut().now_or_never().is_none());

    let prematurely_finished = actors.wait_until_closed().now_or_never().is_some();

    drop(blocked);
    release_gate();

    let result = closing.await;

    if !cleanup && !crash {
        assert_eq!(reply.await, Ok(4));
    }

    let report = stopping.await;

    if prematurely_finished {
        er_bail!(GatedClosureErr::AdmissionTerminated);
    }

    if result.failed() != crash {
        let error = GatedClosureErr::unexpected_close(bytes, cleanup, crash)
            .er_save("closing", result.to_string())
            .er_save("stopping", report.to_string());
        er_bail!(error);
    }
    assert_eq!(report.failed(), crash, "{report}");
    Ok(true)
}

#[wasm_bindgen]
pub async fn cancel_startup_check(url: String) -> Result<bool, JsValue> {
    let (closed, finished) = tokio::sync::oneshot::channel();
    let stalled = group_setup::<GroupWorker>("cancel startup", &url);
    let opening = begin(crate::open_worker(
        stalled,
        Duration::from_secs(1),
        move |report| closed.send(report).unwrap(),
    ));

    drop(opening);
    assert!(!finished.await.unwrap().failed());
    assert!(transport_released());
    Ok(true)
}

#[wasm_bindgen]
pub async fn cancel_configured_check(url: String) -> Result<bool, JsValue> {
    Ok(cancel_configured(&url).await.er_report()?)
}

#[derive(Er)]
pub struct CancelConfiguredErr {
    pub msg: &'static str,
}
async fn cancel_configured(url: &str) -> ErResult<bool, CancelConfiguredErr> {
    let parent = empty_app().await;
    let (done, report) = tokio::sync::oneshot::channel();
    let gated = crate::worker_setup::<GatedWorker>("gated", url, 7, options());
    let starting = begin(run_worker(
        &parent,
        gated,
        Duration::from_secs(1),
        move |r| done.send(r).unwrap(),
    ));

    wait_for_worker_event("configured")
        .await
        .er("wait for configured worker")?;
    let stopped = parent.close_now().await;
    assert!(!stopped.failed(), "{stopped}");
    let (error, _) = starting
        .await
        .err()
        .expect("stopped initializer returned a worker");
    assert!(matches!(error, aktor::AktorStartError::Failed));
    assert!(report.await.is_err());
    assert!(init_dropped());
    Ok(true)
}

#[wasm_bindgen]
pub async fn live_sessions_check(url: String) -> Result<bool, JsValue> {
    Ok(live_sessions(&url).await.er_report()?)
}

#[derive(Er)]
pub struct LiveSessionsErr {
    pub msg: &'static str,
}
async fn live_sessions(url: &str) -> ErResult<bool, LiveSessionsErr> {
    use futures_util::Stream;
    use std::{
        pin::Pin,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
        task::{Context, Wake, Waker},
    };
    struct CountWake(AtomicUsize);
    impl Wake for CountWake {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    let group = crate::open_worker(
        group_setup::<GroupWorker>("sessions", url),
        Duration::from_secs(1),
        |_| {},
    )
    .await
    .er("start sessions")?;
    let worker = group.clone();

    let wake = Arc::new(CountWake(AtomicUsize::new(0)));
    let waker = Waker::from(wake.clone());
    let (_input, mut output) = operation::latest(&worker);

    assert!(
        Pin::new(&mut output)
            .poll_next(&mut Context::from_waker(&waker))
            .is_pending()
    );

    let mut sessions = Vec::new();

    for _ in 0..512 {
        sessions.push(operation::latest(&worker));
    }

    assert_eq!(wake.0.load(Ordering::Relaxed), 0);
    group.close_now().await.into_result().er("close sessions")?;
    Ok(wake.0.load(Ordering::Relaxed) > 0)
}

#[wasm_bindgen]
pub async fn registration_check(url: String, other: bool) -> Result<String, JsValue> {
    Ok(registration(&url, other).await.er_report()?)
}

#[derive(Er)]
pub struct RegistrationErr {
    pub msg: &'static str,
}
async fn registration(url: &str, other: bool) -> ErResult<String, RegistrationErr> {
    if other {
        let group = crate::open_worker(
            crate::worker_setup::<RoleWorker>("other", url, (), options()),
            Duration::from_secs(1),
            |_| {},
        )
        .await
        .er("start other")?;
        let actor = group.clone();

        let output = other_operation(&actor).await;

        group.close_now().await.into_result().er("close other")?;
        return deser_json::to_string(&output).er("encode output");
    }

    let expected = group_setup::<ExpectedSignature>("registration", url);
    let opened = match crate::open_worker(expected, Duration::from_secs(1), |_| {}).await {
        Ok(group) => {
            assert!(!group.close_now().await.failed());
            Ok(())
        }
        Err(error) => Err(error),
    };

    startup_json(opened).er("encode startup")
}

#[derive(Serialize)]
struct Check {
    failed: bool,
    report: String,
    hook_count: usize,
    #[deser(skip_serializing_if = Option::is_none)]
    ordinary_error: Option<bool>,
}

#[wasm_bindgen]
pub async fn group_check(url: String, mode: u32) -> Result<String, JsValue> {
    let check = if mode == 7 {
        group_check_with::<BrokenWorker>(url, mode).await
    } else {
        group_check_with::<GroupWorker>(url, mode).await
    };

    Ok(check.er_report()?)
}

#[derive(Er)]
pub struct GroupCheckErr {
    pub msg: &'static str,
}
async fn group_check_with<C>(url: String, mode: u32) -> ErResult<String, GroupCheckErr>
where
    C: AktorWorkerContract<
            State = u32,
            Role = (),
            Ready = (),
            Config = (),
            StartError: std::error::Error + Send + Sync,
        >,
{
    let (notified, callback) = tokio::sync::oneshot::channel();
    let mut ordinary_error = false;
    let mut deferred = None;
    let grace = match mode {
        2 => Duration::from_millis(300),
        9 | 10 => Duration::from_secs(2),
        _ => Duration::from_secs(5),
    };
    let storage_url = match mode {
        4 | 9 | 10 => format!("{url}?fail_cleanup=true"),
        6 => format!("{url}?wrong_data=true"),
        7 => format!("{url}?fail_data=true"),
        _ => url.clone(),
    };

    let started = aktor::aktor_main(aktor::AktorMainSetup {
        start: async |app| -> ErResult<_, GroupCheckErr> {
            let storage = crate::worker_setup::<C>("storage", &storage_url, (), options());
            let storage = app.start(storage, ()).await.er("start storage")?;

            let audio = group_setup::<RoleWorker>("audio", &format!("{url}?other"));
            let audio = app.start(audio, ()).await.er("start audio")?;

            Ok((storage, audio))
        },
        grace,
        on_close: move |_| notified.send(()).unwrap(),
    })
    .await;
    let group = match started {
        Ok(group) => group,
        Err((_, report)) if mode == 6 => {
            return deser_json::to_string(&Check {
                failed: true,
                report,
                hook_count: usize::from(callback.await.is_ok()),
                ordinary_error: None,
            })
            .er("encode build failure");
        }
        Err(error) => er_bail!("start group", error),
    };
    let (storage, audio) = (*group).clone();
    let work = async {
        assert_eq!(other_operation(&audio).await, 17);

        match mode {
            0 => {
                let value = Portable {
                    options: vec![None, Some(None), Some(Some(7))],
                    map: std::collections::BTreeMap::from([((7, "key".into()), u128::MAX)]),
                    choice: vec![
                        Choice::Text { text: "cat".into() },
                        Choice::Number(u64::MAX),
                    ],
                    limits: (i128::MIN, u128::MAX),
                    invalid: None,
                };

                assert_eq!(roundtrip(&storage, value.clone()).await, value);
                ordinary_error = matches!(operation(&storage, 0).await, Err(InvalidMode(0)));
            }
            1 => {
                deferred = Some(operation(&storage, 1).push());
                core::future::pending::<()>().await;
            }
            2 | 3 => {
                let reply = operation(&storage, mode).push();

                while !storage.executing() {
                    gloo_timers::future::TimeoutFuture::new(1).await;
                }

                group.close_now();
                assert!(reply.now_or_never().is_none());
            }
            9 | 10 => {
                let latest = stranded(&storage, format!("{url}?other"), mode == 10).latest();
                while !storage.executing() {
                    gloo_timers::future::TimeoutFuture::new(1).await;
                }

                let primary = aktor::dispatch::Transport::<u32, BadInput, ()>::request(
                    &storage,
                    aktor::AktorOperation {
                        name: operation::NAME,
                        caller: std::panic::Location::caller(),
                    },
                    BadInput("primary before the cut"),
                );
                assert!(primary.now_or_never().is_none());
                let _held = latest;
                core::future::pending::<()>().await;
            }
            8 => {
                let _reply = bad_output(&storage).push();
                core::future::pending::<()>().await;
            }
            5 => {
                let value = Portable {
                    options: Vec::new(),
                    map: Default::default(),
                    choice: Vec::new(),
                    limits: (0, 0),
                    invalid: Some(RejectedInput),
                };

                drop(roundtrip(&storage, value).push());
                core::future::pending::<()>().await;
            }
            _ => {}
        }
    };
    let report = tokio::select! {
        _ = work => {
            group.close_now().await
        },
        report = group.wait_until_closed() => report,
    };
    assert_eq!(
        report
            .to_string()
            .matches("backup folder is read only")
            .count(),
        usize::from(matches!(mode, 4 | 7 | 9 | 10))
    );

    if mode == 1 {
        assert!(deferred.unwrap().try_take().is_none());
    }

    deser_json::to_string(&Check {
        failed: report.failed(),
        report: report.to_string(),
        hook_count: {
            callback.await.unwrap();
            1
        },
        ordinary_error: Some(ordinary_error),
    })
    .er("encode check")
}

#[wasm_bindgen]
pub async fn group_listener_check(url: String) -> Result<bool, JsValue> {
    Ok(group_listener(&url).await.er_report()?)
}

#[derive(Er)]
pub struct GroupListenerErr;
async fn group_listener(url: &str) -> ErResult<bool, GroupListenerErr> {
    let (notified, callback) = tokio::sync::oneshot::channel();
    let actors = aktor::aktor_main(aktor::AktorMainSetup {
        start: async |app| -> ErResult<_, GroupListenerErr> {
            let mut storage = group_setup::<GroupWorker>("storage", url);
            storage.options.max_outstanding_calls = 1;
            let storage = app.start(storage, ()).await.er(())?;

            let audio = group_setup::<RoleWorker>("audio", &format!("{url}?other"));
            let audio = app.start(audio, ()).await.er(())?;

            let reader = aktor::AktorNew {
                name: "audio reader".into(),
                kind: aktor::AktorKind::BrowserLocal,
                start: aktor::AktorStart::Ready(async |audio: AktorWorker<RoleWorker>| {
                    assert_eq!(other_operation(&audio).await, 17);
                }),
                end: (),
            };
            app.start(reader, &audio).await;

            Ok((storage, audio))
        },
        grace: Duration::from_millis(300),
        on_close: move |_| notified.send(()).unwrap(),
    })
    .await
    .unwrap();
    let (storage, audio) = (*actors).clone();
    let mut reply = operation(&storage, 0).push();
    let ordinary_error = loop {
        if let Some(result) = reply.try_take() {
            break matches!(result, Err(InvalidMode(0)));
        }

        gloo_timers::future::TimeoutFuture::new(1).await;
    };

    assert!(reply.try_take().is_none());

    let mut pending = operation(&storage, 0).push();

    assert!(pending.try_take().is_none());

    let wake = std::sync::Arc::new(ReplyWake {
        changed: tokio::sync::Notify::new(),
    });
    let waker = std::task::Waker::from(wake.clone());

    assert!(
        std::pin::Pin::new(&mut pending)
            .poll(&mut std::task::Context::from_waker(&waker))
            .is_pending()
    );
    assert!(pending.try_take().is_none());
    assert!(
        matches!(
            futures_util::future::select(
                Box::pin(wake.changed.notified()),
                Box::pin(gloo_timers::future::TimeoutFuture::new(2000)),
            )
            .await,
            futures_util::future::Either::Left(_)
        ),
        "try_take replaced the worker reply waker"
    );
    assert!(matches!(pending.try_take(), Some(Err(InvalidMode(0)))));
    assert!(pending.try_take().is_none());
    assert!(actors.wait_until_closed().now_or_never().is_none());
    assert_eq!(other_operation(&audio).await, 17);

    let mut occupied = operation(&storage, 2).into_future();
    assert!((&mut occupied).now_or_never().is_none());

    let mut sending = operation(&storage, 0).into_future();
    assert!((&mut sending).now_or_never().is_none());
    let closing = actors.close_now();

    assert!((&mut sending).now_or_never().is_none());

    drop(sending);
    drop(occupied);

    let report = closing.await;
    callback.await.unwrap();
    assert_eq!(
        actors.wait_until_closed().await.to_string(),
        report.to_string()
    );

    let plain = crate::open_worker(
        crate::worker_setup::<RoleWorker>("audio", &format!("{url}?other"), (), options()),
        Duration::from_secs(5),
        |_| {},
    )
    .await
    .er(())?;
    let _audio = plain.clone();
    let closing = plain.wait_until_closed();
    let shutdown = plain.close_now();

    assert!(!closing.await.failed());
    assert!(!shutdown.await.failed());

    Ok(ordinary_error && report.failed() && report.to_string().contains("storage"))
}

#[wasm_bindgen]
pub async fn group_startup_check(url: String, mode: u32) -> Result<bool, JsValue> {
    Ok(group_startup(url, mode).await.er_report()?)
}

#[derive(Er)]
pub struct GroupStartupErr;
async fn group_startup(url: String, mode: u32) -> ErResult<bool, GroupStartupErr> {
    let (notified, mut callback) = tokio::sync::oneshot::channel();

    let audio = group_setup::<RoleWorker>("audio", &format!("{url}?other"));
    let actors = aktor::aktor_main(aktor::AktorMainSetup {
        start: async |app| app.start(audio, ()).await,
        grace: Duration::from_millis(500),
        on_close: async move |_| {
            notified.send(()).unwrap();
        },
    })
    .await
    .er(())?;
    let audio = &*actors;

    let mut storage_options = options();

    if mode == 0 {
        storage_options.max_outstanding_calls = usize::MAX;
    }

    let storage_url = match mode {
        1 => format!("{url}?fail_setup"),
        2 => format!("{url}?wrong_data=true"),
        _ => url,
    };

    let (observe, closed) = tokio::sync::oneshot::channel();
    let storage = crate::worker_setup::<GroupWorker>("storage", &storage_url, (), storage_options);
    let spawned = run_worker(audio, storage, Duration::from_millis(500), move |report| {
        observe.send(report).unwrap()
    });
    let (failed, report) = spawned.await.err().unwrap();

    assert!(matches!(
        callback.try_recv(),
        Err(tokio::sync::oneshot::error::TryRecvError::Empty)
    ));
    assert_eq!(other_operation(audio).await, 17);

    let typed_data = mode != 1
        || matches!(&failed, aktor::AktorStartError::Application(data) if data.code == 23);
    let stopped = actors.close_now().await;
    callback.await.unwrap();

    let capacity = mode != 0 || report.contains("InvalidCapacity");
    let incompatible = mode != 2 || report.contains("WorkerCause::Build");
    Ok(typed_data && incompatible && capacity && !stopped.failed() && closed.await.is_err())
}

struct ExpectedSignature;

#[aktor::aktor(worker, role = ExpectedSignature, name = "signature")]
async fn expected_signature(_: &u32, _: u32) -> u32 {
    17
}

impl AktorWorkerContract for ExpectedSignature {
    type State = u32;
    type Role = ExpectedSignature;
    type Config = ();
    type Ready = ();
    type StartError = ();
}

#[wasm_bindgen]
pub async fn typed_setup_check(url: String) -> Result<bool, JsValue> {
    let registration = group_setup::<GroupWorker>("registration", &url);
    let (error, report) = crate::open_worker(registration, Duration::from_secs(1), |_| {})
        .await
        .err()
        .unwrap();
    assert!(report.contains("could not open storage"));
    Ok(
        matches!(error, aktor::AktorStartError::Application(data) if data.code == 23 && data.option == Some(None)),
    )
}

struct ReplyWake {
    changed: tokio::sync::Notify,
}
impl std::task::Wake for ReplyWake {
    fn wake(self: std::sync::Arc<Self>) {
        self.changed.notify_one();
    }
}

fn managed_worker(name: &str, url: &str, prepared: bool) -> aktor::AktorWorkerNew<GroupWorker> {
    if prepared {
        group_setup::<GroupWorker>(name, &format!("{url}?configured"))
    } else {
        group_setup::<GroupWorker>(name, url)
    }
}

#[wasm_bindgen]
pub async fn worker_failure_check(
    url: String,
    prepared: bool,
    same_worker: bool,
) -> Result<bool, JsValue> {
    Ok(worker_failure(&url, prepared, same_worker)
        .await
        .er_report()?)
}

#[derive(Er)]
pub struct WorkerFailureErr {
    pub same_worker: bool,
}
async fn worker_failure(
    url: &str,
    prepared: bool,
    same_worker: bool,
) -> ErResult<bool, WorkerFailureErr> {
    let primary = managed_worker("primary", url, prepared);
    if same_worker {
        let app = crate::open_worker(primary, Duration::from_secs(1), |_| {})
            .await
            .er(same_worker)?;
        failed_call(&app, &app, &app).await;
        return Ok(true);
    }

    let secondary = managed_worker("secondary", url, prepared);
    let app = aktor::aktor_main(aktor::AktorMainSetup {
        start: async |app| -> ErResult<_, WorkerFailureErr> {
            let primary = app.start(primary, ()).await.er(same_worker)?;
            let secondary = app.start(secondary, ()).await.er(same_worker)?;

            Ok((primary, secondary))
        },
        grace: Duration::from_secs(1),
        on_close: |_| {},
    })
    .await
    .er(same_worker)?;
    let (primary, secondary) = &*app;
    failed_call(&app, primary, secondary).await;
    Ok(true)
}

async fn failed_call<H>(
    group: &aktor::AktorMain<H>,
    primary: &AktorWorker<GroupWorker>,
    draining: &AktorWorker<GroupWorker>,
) {
    let mut reply = operation(draining, 10).push();

    while !draining.executing() {
        gloo_timers::future::TimeoutFuture::new(1).await;
    }

    let rejection = aktor::dispatch::Transport::<u32, BadInput, ()>::request(
        primary,
        aktor::AktorOperation {
            name: operation::NAME,
            caller: core::panic::Location::caller(),
        },
        BadInput("primary worker sentinel"),
    );
    assert!(rejection.now_or_never().is_none());
    release_gate();

    let report = group.close_now().await;

    assert_eq!(
        report
            .to_string()
            .matches("primary worker sentinel")
            .count(),
        1,
        "{report}"
    );
    assert_eq!(
        report
            .to_string()
            .matches("secondary worker sentinel")
            .count(),
        1
    );
    assert!(reply.try_take().is_none());
    assert!(
        operation(draining, 0)
            .into_future()
            .now_or_never()
            .is_none()
    );
    assert_eq!(
        group.wait_until_closed().await.to_string(),
        report.to_string()
    );
    drop(reply);
}

thread_local! {
    static COUNTED_DECODES: Cell<usize> = const { Cell::new(0) };
}

pub struct BadInput(pub &'static str);
impl Pak for BadInput {
    fn encode_data(&self, _: &mut Writer) -> Result<(), PakError> {
        Err(PakError::new(self.0))
    }

    fn decode_data(_: &mut Reader<'_>) -> Result<Self, PakError> {
        Err(PakError::new("invalid input"))
    }
}

struct CountedOutput(Rc<Cell<usize>>);
impl Pak for CountedOutput {
    fn encode_data(&self, _: &mut Writer) -> Result<(), PakError> {
        Err(PakError::new("decode only probe"))
    }

    fn decode_data(reader: &mut Reader<'_>) -> Result<Self, PakError> {
        let _result: Result<u32, InvalidMode> = reader.read()?;
        let count = COUNTED_DECODES.with(|count| {
            count.set(count.get() + 1);
            count.get()
        });

        Ok(Self(Rc::new(Cell::new(count))))
    }
}

#[wasm_bindgen]
pub async fn deferred_reply_check(url: String, drop_worker: bool) -> Result<bool, JsValue> {
    REJECTED_DECODES.with(|count| count.set(0));
    COUNTED_DECODES.with(|count| count.set(0));

    let group = crate::open_worker(
        crate::worker_setup::<GroupWorker>("deferred", &url, (), options()),
        Duration::from_secs(5),
        |_| {},
    )
    .await
    .unwrap();
    let completed = group.wait_until_closed();
    let mut counted = aktor::dispatch::Transport::<u32, (u32,), CountedOutput>::request(
        &*group,
        aktor::AktorOperation {
            name: operation::NAME,
            caller: core::panic::Location::caller(),
        },
        (0_u32,),
    )
    .push();
    let mut reply = bad_output(&*group).push();
    let closing = group.close_now();
    if drop_worker {
        drop(group);
    }

    let published = closing.await;
    assert!(published.failed(), "{published}");

    assert!(reply.try_take().is_none());
    assert!(published.to_string().contains("output refused"));
    assert_eq!(completed.await.to_string(), published.to_string());
    assert_eq!(REJECTED_DECODES.with(Cell::get), 1);
    assert_eq!(COUNTED_DECODES.with(Cell::get), 1);
    assert_eq!(counted.try_take().unwrap().0.get(), 1);
    assert_eq!(COUNTED_DECODES.with(Cell::get), 1);
    Ok(true)
}

#[wasm_bindgen]
pub async fn optional_worker_check(url: String, crash: bool) -> Result<bool, JsValue> {
    Ok(optional_worker(&url, crash).await.er_report()?)
}

#[derive(Er)]
pub struct OptionalWorkerErr {
    pub msg: &'static str,
}
async fn optional_worker(url: &str, crash: bool) -> ErResult<bool, OptionalWorkerErr> {
    let parent = empty_app().await;
    let archive = group_setup::<GroupWorker>("archive", url);
    let owner = run_worker(&parent, archive, Duration::from_secs(1), |_| {})
        .await
        .er("run archive")?;

    if crash {
        assert!(matches!(
            operation(&owner, 1).await,
            Err(aktor::AktorRunnerEnded)
        ));
    } else {
        assert_eq!(operation(&owner, 0).await.unwrap(), Err(InvalidMode(0)));
    }

    let report = owner.close_now().await;
    assert_eq!(
        report.failed(),
        crash || url.contains("fail_cleanup=true"),
        "{report}"
    );
    parent.close_now().await.into_result().er("close parent")?;
    Ok(true)
}

async fn leave_unready(url: &str) {
    use aktor::AktorStuck;

    let program = format!(
        "{}?startup_gate",
        url.replace("group-worker.js", "gate-worker.js")
    );

    let (done, report) = tokio::sync::oneshot::channel();
    let mut writer = crate::worker_setup::<GatedWorker>("writer", &program, 7, options());
    writer.stuck = AktorStuck::Leave;

    let opening = begin(crate::open_worker(
        writer,
        Duration::from_secs(1),
        move |r| done.send(r).unwrap(),
    ));
    wait_for_worker_event("configured").await.er_unwrap();
    drop(opening);
    assert!(!report.await.unwrap().failed());
    assert!(init_dropped());
}

async fn leave_queued(url: &str, fail_output: bool) {
    use aktor::*;

    let program = format!(
        "{}?configured",
        url.replace("group-worker.js", "gate-worker.js")
    );
    let mut storage = group_setup::<GroupWorker>("storage", &program);
    storage.stuck = AktorStuck::Leave;

    let group = crate::open_worker(storage, Duration::from_secs(1), |_| {})
        .await
        .unwrap();
    let worker = group.clone();
    let running = operation(&worker, 4).push();
    let rejected = if fail_output {
        Some(bad_output(&worker).push())
    } else {
        None
    };
    let queued = operation(&worker, 7).push();

    let stopping = group.close_now();
    assert!(group.wait_until_closed().now_or_never().is_none());
    release_worker();

    assert_eq!(running.await, Ok(4));
    assert_eq!(queued.await, Ok(7));

    let report = stopping.await;
    if let Some(rejected) = rejected {
        assert!(rejected.now_or_never().is_none());
    }

    assert_eq!(report.to_string().contains("output refused"), fail_output);
}

#[wasm_bindgen]
pub async fn optional_group_check(url: String) -> Result<bool, JsValue> {
    Ok(optional_group(&url).await.er_report()?)
}

#[derive(Er)]
pub struct OptionalGroupErr;
async fn optional_group(url: &str) -> ErResult<bool, OptionalGroupErr> {
    let parent = empty_app().await;
    use aktor::*;

    let setup = group_setup::<GroupWorker>;
    let configured = format!("{url}?configured");
    for during_call in [false, true] {
        let archive = setup("archive", &configured);
        let started = run_worker(&parent, archive, Duration::from_millis(100), |_| {})
            .await
            .unwrap();

        if during_call {
            let (input, mut results) = operation(&started, 7).latest();
            assert_eq!(results.next().await, Some(Ok(Ok(7))));

            let (quiet, mut closed) = self::operation::latest(&started);
            drop(quiet);

            let call = async { operation(&started, 1).await };
            let (call, latest) = futures_util::join!(call, results.next());
            assert_eq!(call, Err(AktorRunnerEnded));
            assert_eq!(latest, Some(Err(AktorRunnerEnded)));
            assert_eq!(closed.next().await, None);
            drop(input);
        } else {
            fail_transport();
        }
        assert!(started.close_now().await.failed());
    }

    let [earlier, later] = ["earlier", "later"].map(|name| {
        let mut worker = setup(name, &configured);
        worker.options.max_outstanding_calls = 1;
        worker.stuck = AktorStuck::Leave;
        worker
    });
    let started = aktor_runner(
        &parent,
        AktorRunnerSetup {
            start: async |runner| -> ErResult<_, OptionalGroupErr> {
                let earlier = runner.start(earlier, ()).await.er(())?;
                let later = runner.start(later, ()).await.er(())?;

                Ok((earlier, later))
            },
            grace: Duration::from_millis(300),
            on_close: |_| {},
        },
    )
    .await
    .unwrap();
    let (earlier, later) = &*started;

    let mut admitted = operation(earlier, 2).into_future();
    assert!((&mut admitted).now_or_never().is_none());

    let later = operation(later, 2).push();
    let mut waiting = core::pin::pin!(async { operation(earlier, 9).await });
    assert!(waiting.as_mut().now_or_never().is_none());

    let (admitted, waiting, _, report) =
        futures_util::join!(admitted, waiting, later, started.close_now());
    assert_eq!(admitted, Err(AktorRunnerEnded));
    assert_eq!(waiting, Err(AktorRunnerEnded));
    let report = report.to_string();
    assert!(
        report.contains("Shutdown did not start cleanup for earlier"),
        "{report}"
    );

    for (query, expected) in [
        ("interval", "ZeroInterval"),
        ("crash", "entered worker initializer"),
    ] {
        let program = format!("{configured}&mode={query}");
        let grace = Duration::from_millis(100);
        let failed = run_worker(&parent, setup(query, &program), grace, |_| {}).await;
        let (_, report) = failed.err().unwrap();
        assert!(report.contains(expected), "{report}");

        let failed = crate::open_worker(setup(query, &program), grace, |_| {}).await;
        let (_, report) = failed.err().unwrap();
        assert!(report.contains(expected), "{report}");
    }

    break_post();
    let posting = setup("initialize post", &configured);
    let failed = run_worker(&parent, posting, Duration::from_millis(100), |_| {}).await;
    restore_post();
    let (error, _) = failed.err().unwrap();
    assert!(matches!(error, aktor::AktorStartError::Failed));

    let mut invalid = setup("empty byte budget", &configured);
    invalid.options.max_outstanding_bytes = 0;
    let invalid = crate::open_worker(invalid, Duration::from_millis(100), |_| {})
        .await
        .err()
        .expect("empty byte budget admitted");
    assert!(invalid.1.contains("InvalidByteBudget(0)"), "{}", invalid.1);
    let missing = aktor_main(AktorMainSetup {
        start: async |app| -> ErResult<(), OptionalGroupErr> {
            let preferences = setup("preferences", &configured);
            app.start(preferences, ()).await.er(())?;

            let unavailable = setup("unavailable", "/missing-worker.js");
            app.start(unavailable, ()).await.er(())?;

            Ok(())
        },
        grace: Duration::from_millis(100),
        on_close: |_| {},
    });
    let (_, failed) = missing.await.err().expect("missing worker passed startup");
    assert!(failed.contains("/missing-worker.js"));
    let replacement = setup("replacement", &configured);
    let replacement = run_worker(&parent, replacement, Duration::from_millis(100), |_| {})
        .await
        .unwrap();
    assert!(!replacement.close_now().await.failed());

    let typed_program = format!("{configured}&mode=typed_error");
    let mut turso = setup("turso", &typed_program);
    turso.stuck = AktorStuck::Leave;

    let attempt = crate::open_worker(turso, Duration::from_millis(100), |_| {});
    let (failure, report) = attempt.await.err().unwrap();
    assert!(
        matches!(
            &failure,
            aktor::AktorStartError::Application(data) if data.code == 42 && data.option == Some(None)
        ),
        "{report}"
    );
    assert!(report.contains("wrong storage key"));

    leave_unready(url).await;
    leave_queued(url, false).await;
    leave_queued(url, true).await;

    parent.close_now().await.into_result().er(())?;
    Ok(true)
}

#[wasm_bindgen]
pub async fn incompatible_owner_check(url: String, startup: bool) -> Result<bool, JsValue> {
    Ok(incompatible_owner(&url, startup).await.er_report()?)
}

#[derive(Er)]
pub struct IncompatibleOwnerErr {
    pub msg: &'static str,
}
async fn incompatible_owner(url: &str, startup: bool) -> ErResult<bool, IncompatibleOwnerErr> {
    let (closed, stopped) = tokio::sync::oneshot::channel();
    let preflight = group_setup::<WrongDataWorker>("preflight", url);
    let opening = begin(crate::open_worker(
        preflight,
        Duration::from_secs(1),
        move |report| closed.send(report).unwrap(),
    ));
    if startup {
        wait_for_worker_event("configured")
            .await
            .er("configured event")?;
        drop(opening);
        stopped
            .await
            .er("cancelled startup")?
            .into_result()
            .er("cancelled cleanup")?;
        return Ok(shutdown_started() && transport_released());
    }

    let Err((error, report)) = opening.await else {
        er_bail!("a worker with the wrong build started");
    };
    Ok(matches!(error, aktor::AktorStartError::Failed) && report.contains("WorkerCause::Build"))
}
