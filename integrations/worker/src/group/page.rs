use super::*;
use crate::{browser::page::startup_json, open_worker, worker_setup};
use aktor::{AktorTryDefinition, AktorWebWorker};
use deser::Serialize;
use futures_util::FutureExt;
use std::{cell::RefCell, future::Future, pin::Pin, rc::Rc};

thread_local! { static CLOSING: RefCell<Option<aktor::AktorMain<AktorWebWorker<GroupWorker>>>> = const { RefCell::new(None) }; }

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

fn failed_and_text(closed: aktor::AktorClosed) -> (bool, String) {
    match closed {
        Ok(()) => (false, String::new()),
        Err((_, report)) => (true, report),
    }
}

fn empty_app() -> aktor::AktorMain {
    aktor::aktor_app(aktor::AktorAppSetup {
        grace: Duration::from_secs(1),
        on_failure: Box::new(|(_, report)| eprintln!("{report}")),
        on_close: Box::new(|_| {}),
        process: aktor::AktorProcess::KeepRunning,
    })
}

async fn run_worker<S: AktorWebWorkerContract>(
    parent: &impl aktor::AktorApp,
    worker: impl AktorTryDefinition<AktorWebWorker<S>, CleanupData>,
    grace: Duration,
    on_close: impl FnOnce(aktor::AktorClosed) + 'static,
) -> Result<
    aktor::AktorRunner<aktor::AktorInRunner<AktorWebWorker<S>>>,
    (aktor::AktorStartError<CleanupData>, String),
> {
    aktor::aktor_runner(
        parent,
        aktor::AktorRunnerSetup {
            start: async |runner| runner.start(worker, ()).await,
            grace: aktor::AktorGrace::Own(grace),
            on_close: aktor::AktorOnClose::Tell(Box::new(on_close)),
        },
    )
    .await
}

struct ClosingInput;
impl Encode for ClosingInput {
    fn encode_data(&self, writer: &mut Writer) -> Result<(), PakError> {
        let worker = CLOSING.with(|worker| worker.borrow_mut().take()).unwrap();
        worker.close_now();
        writer.write(&7u32)
    }
}
impl Pak for ClosingInput {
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

    let actors = open_worker(
        worker_setup::<GroupWorker>("serialization shutdown", url, ()),
        Duration::from_secs(5),
        |_| {},
    )
    .await
    .er("start serialization shutdown")?;

    CLOSING.with(|stored| *stored.borrow_mut() = Some(actors.clone()));

    let mut request = Transport::<GroupWorker, ClosingInput, Result<u32, InvalidMode>>::request(
        &actors,
        AktorOperation {
            name: operation::NAME,
            caller: std::panic::Location::caller(),
        },
        ClosingInput,
    );

    assert!((&mut request).now_or_never().is_none());
    if actors.outstanding() != 0 {
        assert_eq!(request.await, Ok(7));
    }

    actors.closed().await.er("close during serialization")?;
    assert_eq!(actors.outstanding(), 0);
    actors.close_now().await.er("close it again")?;

    let actors = open_worker(
        worker_setup::<GroupWorker>("posting failure", url, ()),
        Duration::from_secs(5),
        |_| {},
    )
    .await
    .er("start posting failure")?;

    break_post();
    let reply = operation(&actors, 0).push();
    restore_post();
    assert!(reply.now_or_never().is_none());
    assert!(actors.closed().await.is_err());

    Ok(true)
}

#[wasm_bindgen]
pub async fn closure_check(url: String, cleanup: bool, crash: bool) -> Result<bool, JsValue> {
    Ok(gated_closure(&url, cleanup, crash).await.er_report()?)
}

#[derive(Er)]
pub enum GatedClosureErr {
    AdmissionTerminated,
    UnexpectedClose { cleanup: bool, crash: bool },
}
async fn gated_closure(url: &str, cleanup: bool, crash: bool) -> ErResult<bool, GatedClosureErr> {
    let gated = worker_setup::<GroupWorker>("gated", url, ()).capacity(1);
    let actors = open_worker(gated, Duration::from_secs(2), |_| {})
        .await
        .unwrap();

    let mode = if cleanup {
        7
    } else if crash {
        5
    } else {
        4
    };
    let mut reply = operation(&actors, mode).into_future();

    if cleanup {
        assert_eq!((&mut reply).await, Ok(7));
    } else {
        assert!((&mut reply).now_or_never().is_none());
        while !actors.executing() {
            gloo_timers::future::TimeoutFuture::new(0).await;
        }

        let gave_up = operation(&actors, 9).into_future();
        assert!(gave_up.now_or_never().is_none());
    }

    let mut in_line = operation(&actors, 7).into_future();
    let mut blocked = operation(&actors, 9).into_future();
    let mut waiting = operation(&actors, 8).into_future();

    if !cleanup {
        assert!((&mut in_line).now_or_never().is_none());
        assert!((&mut blocked).now_or_never().is_none());
        assert!((&mut waiting).now_or_never().is_none());
    }

    let closing = actors.closed();
    let stopping = actors.close_now();
    if cleanup {
        while !shutdown_started() {
            gloo_timers::future::TimeoutFuture::new(0).await;
        }
    }
    assert!((&mut blocked).now_or_never().is_none());

    let prematurely_finished = actors.closed().now_or_never().is_some();

    drop(blocked);
    release_gate();

    let result = closing.await;

    if !cleanup && !crash {
        assert_eq!(reply.await, Ok(4));
        assert_eq!(in_line.await, Ok(7));
        assert_eq!(waiting.await, Ok(8));
    }

    let stopped = stopping.await;

    if prematurely_finished {
        er_bail!(GatedClosureErr::AdmissionTerminated);
    }

    if result.is_err() != crash {
        let error = GatedClosureErr::unexpected_close(cleanup, crash)
            .er_save("closing", format!("{result:?}"))
            .er_save("stopping", format!("{stopped:?}"));
        er_bail!(error);
    }
    assert_eq!(stopped.is_err(), crash, "{stopped:?}");
    Ok(true)
}

#[wasm_bindgen]
pub async fn cancel_startup_check(url: String) -> Result<bool, JsValue> {
    let (closed, finished) = tokio::sync::oneshot::channel();
    let stalled = worker_setup::<GroupWorker>("cancel startup", &url, ());
    let opening = begin(open_worker(
        stalled,
        Duration::from_secs(1),
        move |report| closed.send(report).unwrap(),
    ));

    drop(opening);
    finished.await.unwrap().unwrap();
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
    let parent = empty_app();
    let (done, report) = tokio::sync::oneshot::channel();
    let gated = worker_setup::<GatedWorker>("gated", url, 7);
    let starting = begin(run_worker(
        &parent,
        gated,
        Duration::from_secs(1),
        move |r| done.send(r).unwrap(),
    ));

    wait_for_worker_event("configured")
        .await
        .er("wait for configured worker")?;
    parent.close_now().await.er("close parent")?;
    let (error, _) = starting
        .await
        .expect_err("stopped initializer returned a worker");
    assert!(matches!(error, aktor::AktorStartError::Stopped));
    report.await.unwrap().unwrap();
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

    let group = open_worker(
        worker_setup::<GroupWorker>("sessions", url, ()),
        Duration::from_secs(1),
        |_| {},
    )
    .await
    .er("start sessions")?;

    let wake = Arc::new(CountWake(AtomicUsize::new(0)));
    let waker = Waker::from(wake.clone());
    let (_input, mut output) = operation::latest(&group);

    assert!(
        Pin::new(&mut output)
            .poll_next(&mut Context::from_waker(&waker))
            .is_pending()
    );

    group.close_now().await.er("close sessions")?;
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
        let group = open_role("other", url, Duration::from_secs(1))
            .await
            .er("start other")?;
        let output = other_operation(&group).await;

        group.close_now().await.er("close other")?;
        return deser_json::to_string(&output).er("encode output");
    }

    let expected = worker_setup::<ExpectedSignature>("registration", url, ());
    let opened = match open_worker(expected, Duration::from_secs(1), |_| {}).await {
        Ok(group) => {
            group.close_now().await.er("close registration")?;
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
    #[deser(skip_serializing_if = Option::is_none)]
    ordinary_error: Option<bool>,
}

#[wasm_bindgen]
pub async fn group_check(url: String, mode: u32) -> Result<String, JsValue> {
    let check = if mode == 7 {
        broken_end(&format!("{url}?fail_data=true")).await
    } else {
        group_calls(url, mode).await
    }
    .er_report()?;

    Ok(deser_json::to_string(&check)
        .er::<GroupCheckErr>("encode check")
        .er_report()?)
}

#[derive(Er)]
pub struct GroupCheckErr {
    pub msg: &'static str,
}
async fn broken_end(url: &str) -> ErResult<Check, GroupCheckErr> {
    let storage = worker_setup::<BrokenWorker>("storage", url, ());
    let group = open_worker(storage, Duration::from_secs(5), |_| {})
        .await
        .er("start storage")?;

    let (failed, report) = failed_and_text(group.close_now().await);

    Ok(Check {
        failed,
        report,
        ordinary_error: None,
    })
}

async fn group_calls(mut url: String, mode: u32) -> ErResult<Check, GroupCheckErr> {
    let audio_url = format!("{url}?other");
    if matches!(mode, 4 | 9 | 10) {
        url.push_str("?fail_cleanup=true");
    }

    let storage = worker_setup::<GroupWorker>("storage", &url, ());
    let audio = role_setup("audio", &audio_url);
    let mut ordinary_error = false;
    let mut deferred = None;
    let grace = match mode {
        2 => Duration::from_millis(300),
        _ => Duration::from_secs(5),
    };

    let group = aktor::aktor_main(aktor::AktorMainSetup {
        start: async |app| -> ErResult<_, GroupCheckErr> {
            let storage = app.start(storage, ()).await.er("start storage")?;
            let audio = app.start(audio, ()).await;

            Ok((storage, audio))
        },
        grace,
        on_failure: Box::new(|(_, report)| eprintln!("{report}")),
        on_close: Box::new(|_| {}),
        process: aktor::AktorProcess::KeepRunning,
    })
    .await
    .er("start group")?;
    let (storage, audio) = &*group;
    let work = async {
        assert_eq!(other_operation(audio).await, 17);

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

                assert_eq!(roundtrip(storage, value.clone()).await, value);
                ordinary_error = matches!(operation(storage, 0).await, Err(InvalidMode(0)));
            }
            1 => {
                deferred = Some(operation(storage, 1).push());
                core::future::pending::<()>().await;
            }
            2 | 3 => {
                let reply = operation(storage, mode).push();

                while !storage.executing() {
                    gloo_timers::future::TimeoutFuture::new(1).await;
                }

                group.close_now();
                assert!(reply.now_or_never().is_none());
            }
            9 | 10 => {
                let latest = stranded(storage, audio_url, mode == 10).latest();
                while !storage.executing() {
                    gloo_timers::future::TimeoutFuture::new(1).await;
                }

                let primary = aktor::dispatch::Transport::<GroupWorker, BadInput, ()>::request(
                    storage,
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
            11 => {
                let _answered = operation(storage, 11).push();
                let _next = operation(storage, 2).push();
                core::future::pending::<()>().await;
            }
            12 | 13 => {
                let _reply = operation(storage, mode).push();
                core::future::pending::<()>().await;
            }
            8 => {
                let _reply = bad_output(storage).push();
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

                drop(roundtrip(storage, value).push());
                core::future::pending::<()>().await;
            }
            _ => {}
        }
    };
    let closed = tokio::select! {
        _ = work => {
            group.close_now().await
        },
        closed = group.closed() => closed,
    };
    let (failed, report) = failed_and_text(closed);
    assert_eq!(
        report.matches("backup folder is read only").count(),
        usize::from(matches!(mode, 4 | 9 | 10)),
        "{report}"
    );

    if mode == 1 {
        assert!(deferred.unwrap().try_take().is_none());
    }

    Ok(Check {
        failed,
        report,
        ordinary_error: Some(ordinary_error),
    })
}

#[derive(Serialize)]
struct Panicked {
    report: String,
    ms: f64,
    grace_ms: f64,
}

#[wasm_bindgen]
pub async fn panic_check(url: String, mode: String) -> Result<String, JsValue> {
    Ok(panicking(&url, &mode).await.er_report()?)
}

#[derive(Er)]
pub struct PanickingErr;
async fn panicking(url: &str, mode: &str) -> ErResult<String, PanickingErr> {
    let began = js_sys::Date::now();
    let grace = Duration::from_secs(5);
    let program = format!("{url}?configured&mode={mode}");
    let storage = worker_setup::<GroupWorker>("storage", &program, ());
    let started = open_worker(storage, grace, |_| {}).await;

    let report = match started {
        Err((_, report)) => report,
        Ok(app) => {
            let (call, closes) = match mode {
                "panic_end" => (None, true),
                "panic_stop" => (Some(14), true),
                "panic_late_stop" => (Some(15), true),
                "close_itself" => (Some(16), false),
                _ => (Some(1), false),
            };
            let _reply = call.map(|call| operation(&app, call).push());
            while call.is_some() && closes && !app.executing() {
                gloo_timers::future::TimeoutFuture::new(1).await;
            }

            if closes {
                app.close_now();
            }
            failed_and_text(app.closed().await).1
        }
    };

    deser_json::to_string(&Panicked {
        report,
        ms: js_sys::Date::now() - began,
        grace_ms: grace.as_millis() as f64,
    })
    .er(())
}

#[wasm_bindgen]
pub async fn reply_check(url: String) -> Result<bool, JsValue> {
    Ok(reply(&url).await.er_report()?)
}

#[derive(Er)]
pub struct ReplyErr;
async fn reply(url: &str) -> ErResult<bool, ReplyErr> {
    let storage = worker_setup::<GroupWorker>("storage", url, ()).capacity(1);
    let app = open_worker(storage, Duration::from_millis(300), |_| {})
        .await
        .er(())?;

    let mut pending = operation(&app, 0).push();
    assert!(pending.try_take().is_none());

    let wake = std::sync::Arc::new(ReplyWake {
        changed: tokio::sync::Notify::new(),
    });
    let waker = std::task::Waker::from(wake.clone());

    assert!(
        Pin::new(&mut pending)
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

    let mut occupied = operation(&app, 2).into_future();
    assert!((&mut occupied).now_or_never().is_none());

    let mut sending = operation(&app, 0).into_future();
    assert!((&mut sending).now_or_never().is_none());

    let closing = app.close_now();
    assert!((&mut sending).now_or_never().is_none());

    drop(sending);
    drop(occupied);

    let closed = closing.await;
    Ok(closed.is_err_and(|(_, report)| report.contains("storage")))
}

#[wasm_bindgen]
pub async fn group_startup_check(url: String) -> Result<bool, JsValue> {
    Ok(group_startup(&url).await.er_report()?)
}

#[derive(Er)]
pub struct GroupStartupErr;
async fn group_startup(url: &str) -> ErResult<bool, GroupStartupErr> {
    let app = open_role("audio", &format!("{url}?other"), Duration::from_millis(500))
        .await
        .er(())?;

    let storage = worker_setup::<GroupWorker>("storage", &format!("{url}?fail_setup"), ());
    let started = run_worker(&app, storage, Duration::from_millis(500), |_| {}).await;
    let failed = started.err().unwrap().0;

    assert_eq!(other_operation(&*app).await, 17);
    app.close_now().await.er(())?;

    Ok(matches!(failed, aktor::AktorStartError::Failed(data) if data.code == 23))
}

struct WrongDataWorker;
impl AktorWebWorkerContract for WrongDataWorker {
    type Config = ();
    type Start = AktorWebWorkerStart::Try<String>;
}

struct ExpectedSignature;
impl AktorWebWorkerContract for ExpectedSignature {
    type Config = ();
    type Start = AktorWebWorkerStart::Try<()>;
}

#[aktor::aktor(worker, name = "signature")]
async fn expected_signature(_: &ExpectedSignature, _: u32) -> u32 {
    17
}

struct ReplyWake {
    changed: tokio::sync::Notify,
}
impl std::task::Wake for ReplyWake {
    fn wake(self: std::sync::Arc<Self>) {
        self.changed.notify_one();
    }
}

#[wasm_bindgen]
pub async fn worker_failure_check(url: String, same_worker: bool) -> Result<bool, JsValue> {
    Ok(worker_failure(&url, same_worker).await.er_report()?)
}

#[derive(Er)]
pub struct WorkerFailureErr {
    pub same_worker: bool,
}
async fn worker_failure(url: &str, same_worker: bool) -> ErResult<bool, WorkerFailureErr> {
    let primary = worker_setup::<GroupWorker>("primary", url, ());
    if same_worker {
        let app = open_worker(primary, Duration::from_secs(1), |_| {})
            .await
            .er(same_worker)?;
        failed_call(&app, &app, &app).await;
        return Ok(true);
    }

    let secondary = worker_setup::<GroupWorker>("secondary", url, ());
    let app = aktor::aktor_main(aktor::AktorMainSetup {
        start: async |app| -> ErResult<_, WorkerFailureErr> {
            let primary = app.start(primary, ()).await.er(same_worker)?;
            let secondary = app.start(secondary, ()).await.er(same_worker)?;

            Ok((primary, secondary))
        },
        grace: Duration::from_secs(1),
        on_failure: Box::new(|(_, report)| eprintln!("{report}")),
        on_close: Box::new(|_| {}),
        process: aktor::AktorProcess::KeepRunning,
    })
    .await
    .er(same_worker)?;
    let (primary, secondary) = &*app;
    failed_call(&app, primary, secondary).await;
    Ok(true)
}

async fn failed_call<H>(
    group: &aktor::AktorMain<H>,
    primary: &AktorWebWorker<GroupWorker>,
    draining: &AktorWebWorker<GroupWorker>,
) {
    let mut reply = operation(draining, 10).push();

    while !draining.executing() {
        gloo_timers::future::TimeoutFuture::new(1).await;
    }

    let rejection = aktor::dispatch::Transport::<GroupWorker, BadInput, ()>::request(
        primary,
        aktor::AktorOperation {
            name: operation::NAME,
            caller: core::panic::Location::caller(),
        },
        BadInput("primary worker sentinel"),
    );
    assert!(rejection.now_or_never().is_none());
    release_gate();

    let report = group.close_now().await.unwrap_err().1;

    assert!(report.contains("primary worker sentinel"), "{report}");
    assert_eq!(
        report.matches("secondary worker sentinel").count(),
        1,
        "{report}"
    );
    assert!(reply.try_take().is_none());
    assert!(
        operation(draining, 0)
            .into_future()
            .now_or_never()
            .is_none()
    );
    let (_, again) = group.closed().await.unwrap_err();
    assert_eq!(again, report);
    drop(reply);
}

thread_local! {
    static COUNTED_DECODES: Cell<usize> = const { Cell::new(0) };
}

pub struct BadInput(pub &'static str);
impl Encode for BadInput {
    fn encode_data(&self, _: &mut Writer) -> Result<(), PakError> {
        Err(PakError::new(self.0))
    }
}
impl Pak for BadInput {
    fn decode_data(_: &mut Reader<'_>) -> Result<Self, PakError> {
        Err(PakError::new("invalid input"))
    }
}

struct CountedOutput(Rc<Cell<usize>>);
impl Encode for CountedOutput {
    fn encode_data(&self, _: &mut Writer) -> Result<(), PakError> {
        Err(PakError::new("decode only probe"))
    }
}
impl Pak for CountedOutput {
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

    let group = open_worker(
        worker_setup::<GroupWorker>("deferred", &url, ()),
        Duration::from_secs(5),
        |_| {},
    )
    .await
    .unwrap();
    let completed = group.closed();
    let mut counted = aktor::dispatch::Transport::<GroupWorker, (u32,), CountedOutput>::request(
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

    let (_, published) = closing.await.unwrap_err();

    assert!(reply.try_take().is_none());
    assert!(published.contains("output refused"), "{published}");
    assert_eq!(completed.await.unwrap_err().1, published);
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
    let parent = empty_app();
    let archive = worker_setup::<GroupWorker>("archive", url, ());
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

    let closed = owner.close_now().await;
    assert_eq!(
        closed.is_err(),
        crash || url.contains("fail_cleanup=true"),
        "{closed:?}"
    );
    parent.close_now().await.er("close parent")?;
    Ok(true)
}

async fn leave_unready(url: &str) {
    use aktor::AktorStuck;

    let program = format!(
        "{}?startup_gate",
        url.replace("group-worker.js", "gate-worker.js")
    );

    let (done, closed) = tokio::sync::oneshot::channel();
    let mut writer = worker_setup::<GatedWorker>("writer", &program, 7);
    writer.stuck = AktorStuck::Leave;

    let opening = begin(open_worker(writer, Duration::from_secs(1), move |r| {
        done.send(r).unwrap()
    }));
    wait_for_worker_event("configured").await.er_unwrap();
    drop(opening);
    closed.await.unwrap().unwrap();
    assert!(init_dropped());
}

async fn leave_queued(url: &str, fail_output: bool) {
    use aktor::*;

    let program = format!(
        "{}?configured",
        url.replace("group-worker.js", "gate-worker.js")
    );
    let mut storage = worker_setup::<GroupWorker>("storage", &program, ());
    storage.stuck = AktorStuck::Leave;

    let group = open_worker(storage, Duration::from_secs(1), |_| {})
        .await
        .unwrap();

    let running = operation(&group, 4).push();
    let rejected = if fail_output {
        Some(bad_output(&group).push())
    } else {
        None
    };
    let queued = operation(&group, 7).push();

    let stopping = group.close_now();
    assert!(group.closed().now_or_never().is_none());
    release_gate();

    assert_eq!(running.await, Ok(4));
    assert_eq!(queued.await, Ok(7));

    let closed = stopping.await;
    if let Some(rejected) = rejected {
        assert!(rejected.now_or_never().is_none());
    }

    assert_eq!(
        format!("{closed:?}").contains("output refused"),
        fail_output,
        "{closed:?}"
    );
}

#[wasm_bindgen]
pub async fn optional_group_check(url: String) -> Result<bool, JsValue> {
    Ok(optional_group(&url).await.er_report()?)
}

#[derive(Er)]
pub struct OptionalGroupErr;
async fn optional_group(url: &str) -> ErResult<bool, OptionalGroupErr> {
    let parent = empty_app();
    use aktor::*;

    let setup = worker_setup::<GroupWorker>;
    let configured = format!("{url}?configured");
    for during_call in [false, true] {
        let archive = setup("archive", &configured, ());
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

            let (late, mut refused) = self::operation::latest(&started);
            late.send(7);
            drop(late);
            assert_eq!(refused.next().await, Some(Err(AktorRunnerEnded)));
        } else {
            fail_transport();
        }
        assert!(started.close_now().await.is_err());
    }

    let [earlier, later] = ["earlier", "later"].map(|name| {
        let mut worker = setup(name, &configured, ());
        worker.stuck = AktorStuck::Leave;
        worker.capacity(1)
    });
    let started = aktor_runner(
        &parent,
        AktorRunnerSetup {
            start: async |runner| -> ErResult<_, OptionalGroupErr> {
                let earlier = runner.start(earlier, ()).await.er(())?;
                let later = runner.start(later, ()).await.er(())?;

                Ok((earlier, later))
            },
            grace: aktor::AktorGrace::Own(Duration::from_millis(300)),
            on_close: aktor::AktorOnClose::ToApp,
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

    let (admitted, waiting, _, closed) =
        futures_util::join!(admitted, waiting, later, started.close_now());
    assert_eq!(admitted, Err(AktorRunnerEnded));
    assert_eq!(waiting, Err(AktorRunnerEnded));
    let report = format!("{closed:?}");
    assert!(
        report.contains("earlier exceeded its shutdown grace"),
        "{report}"
    );

    for (query, expected) in [
        ("interval", "ZeroInterval"),
        ("crash", "entered worker initializer"),
    ] {
        let program = format!("{configured}&mode={query}");
        let grace = Duration::from_millis(100);
        let failed = run_worker(&parent, setup(query, &program, ()), grace, |_| {}).await;
        let (_, report) = failed.err().unwrap();
        assert!(report.contains(expected), "{report}");
    }

    break_post();
    let posting = setup("initialize post", &configured, ());
    let failed = run_worker(&parent, posting, Duration::from_millis(100), |_| {}).await;
    restore_post();
    let (error, _) = failed.err().unwrap();
    assert!(matches!(error, aktor::AktorStartError::NeverRan));

    let missing = aktor_main(AktorMainSetup {
        start: async |app| -> ErResult<(), OptionalGroupErr> {
            let preferences = setup("preferences", &configured, ());
            app.start(preferences, ()).await.er(())?;

            let unavailable = setup("unavailable", "/missing-worker.js", ());
            app.start(unavailable, ()).await.er(())?;

            Ok(())
        },
        grace: Duration::from_millis(100),
        on_failure: Box::new(|(_, report)| eprintln!("{report}")),
        on_close: Box::new(|_| {}),
        process: aktor::AktorProcess::KeepRunning,
    });
    let (_, failed) = missing.await.expect_err("missing worker passed startup");
    assert!(failed.contains("/missing-worker.js"), "{failed}");

    let rolled_back = aktor_main(AktorMainSetup {
        start: async |app| -> ErResult<(), OptionalGroupErr> {
            let turso = setup("turso", &format!("{configured}&mode=end"), ());
            app.start(turso, ()).await.er(())?;

            er_bail!(OptionalGroupErr)
        },
        grace: Duration::from_millis(300),
        on_failure: Box::new(|(_, report)| eprintln!("{report}")),
        on_close: Box::new(|_| {}),
        process: aktor::AktorProcess::KeepRunning,
    });
    let (error, report) = rolled_back.await.err().unwrap();
    assert!(
        matches!(error, AktorStartError::Failed(OptionalGroupErr)),
        "{report}"
    );
    assert!(report.contains("thrown inside end"), "{report}");

    leave_unready(url).await;
    leave_queued(url, false).await;
    leave_queued(url, true).await;

    parent.close_now().await.er(())?;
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
    let preflight = worker_setup::<WrongDataWorker>("preflight", url, ());
    let opening = begin(open_worker(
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
            .er("cancelled cleanup")?;
        return Ok(shutdown_started() && transport_released());
    }

    let Err((error, report)) = opening.await else {
        er_bail!("a worker with the wrong build started");
    };
    Ok(matches!(error, aktor::AktorStartError::NeverRan) && report.contains("WorkerCause::Build"))
}
