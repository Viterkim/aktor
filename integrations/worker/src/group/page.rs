use super::*;
use crate::{browser::page::startup_json, open_worker, page_app, worker_setup};
use aktor::{
    AktorApp, AktorClosed, AktorInRunner, AktorOnClose, AktorOperation, AktorRunner,
    AktorRunnerEnded, AktorRunnerSetup, AktorStartError, AktorTryDefinition, AktorWebWorker,
    aktor_runner, aktor_start, dispatch::Transport,
};
use deser::Serialize;
use futures_util::{
    FutureExt, Stream,
    future::{Either, select},
};
use gloo_timers::future::TimeoutFuture;
use std::{
    cell::RefCell,
    collections::BTreeMap,
    future::{Future, pending},
    panic::Location,
    pin::{Pin, pin},
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Wake, Waker},
};
use tokio::sync::{Notify, oneshot};
use wasm_bindgen_futures::JsFuture;

thread_local! {
    static CLOSING: RefCell<Option<AktorApp>> = const { RefCell::new(None) };
}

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
    JsFuture::from(worker_event(name))
        .await
        .er_val(|thrown| (name, thrown))?;

    Ok(())
}

pub fn begin<F: Future>(starting: F) -> Pin<Box<F>> {
    let mut starting = Box::pin(starting);
    assert!(starting.as_mut().now_or_never().is_none());
    starting
}

fn close_report(closed: AktorClosed) -> (bool, String) {
    match closed {
        Ok(()) => (false, String::new()),
        Err((_, report)) => (true, report),
    }
}

async fn run_worker<S: AktorWebWorkerContract>(
    app: &AktorApp,
    worker: impl AktorTryDefinition<AktorWebWorker<S>, CleanupData>,
    on_close: impl FnOnce(AktorClosed) + 'static,
) -> Result<AktorRunner<AktorInRunner<AktorWebWorker<S>>>, (AktorStartError<CleanupData>, String)> {
    let runner = aktor_runner(AktorRunnerSetup::InApp {
        app,
        on_close: AktorOnClose::Tell(Box::new(on_close)),
    });

    aktor_start(runner, worker).await
}

#[derive(Pak)]
#[pak(as = u32)]
struct ClosingInput;
impl From<&ClosingInput> for u32 {
    fn from(_: &ClosingInput) -> Self {
        let app = CLOSING.take().unwrap();
        app.close_now();
        7
    }
}
impl From<u32> for ClosingInput {
    fn from(_: u32) -> Self {
        Self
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
    let (worker, app) = open_worker(
        worker_setup::<GroupWorker>("serialization shutdown", url, ()),
        Duration::from_secs(5),
    )
    .await
    .er("start serialization shutdown")?;

    CLOSING.set(Some(app.clone()));

    let mut request = Transport::<GroupWorker, ClosingInput, Result<u32, InvalidMode>>::request(
        &worker,
        AktorOperation {
            name: operation::NAME,
            caller: Location::caller(),
        },
        ClosingInput,
    );

    assert!((&mut request).now_or_never().is_none());
    if worker.outstanding() != 0 {
        assert_eq!(request.await, Ok(7));
    }

    app.closed().await.er("close during serialization")?;
    assert_eq!(worker.outstanding(), 0);
    app.close_now().await.er("close actor group again")?;

    let (worker, app) = open_worker(
        worker_setup::<GroupWorker>("posting failure", url, ()),
        Duration::from_secs(5),
    )
    .await
    .er("start posting failure")?;

    break_post();
    let reply = operation(&worker, 0).push();
    restore_post();
    assert!(reply.now_or_never().is_none());
    assert!(app.closed().await.is_err());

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
    let (worker, app) = open_worker(gated, Duration::from_secs(2)).await.unwrap();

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
            TimeoutFuture::new(0).await;
        }

        assert!(operation(&worker, 9).into_future().now_or_never().is_none());
    }

    let mut queued = operation(&worker, 7).into_future();
    let mut blocked = operation(&worker, 9).into_future();
    let mut waiting = operation(&worker, 8).into_future();

    if !cleanup {
        assert!((&mut queued).now_or_never().is_none());
        assert!((&mut blocked).now_or_never().is_none());
        assert!((&mut waiting).now_or_never().is_none());
    }

    let closing = app.closed();
    let stopping = app.close_now();
    if cleanup {
        while !shutdown_started() {
            TimeoutFuture::new(0).await;
        }
    }
    assert!((&mut blocked).now_or_never().is_none());

    let closed_early = app.closed().now_or_never().is_some();

    drop(blocked);
    release_gate();

    let result = closing.await;

    if !cleanup && !crash {
        assert_eq!(reply.await, Ok(4));
        assert_eq!(queued.await, Ok(7));
        assert_eq!(waiting.await, Ok(8));
    }

    let stopped = stopping.await;

    if closed_early {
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
    let stalled = worker_setup::<GroupWorker>("cancel startup", &url, ());
    let app = page_app(Duration::from_secs(1));

    drop(begin(aktor_start(&app, stalled)));
    while !transport_released() {
        TimeoutFuture::new(1).await;
    }

    app.close_now().await.unwrap();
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
    let parent = page_app(Duration::from_secs(1));
    let (done, report) = oneshot::channel();
    let gated = worker_setup::<GatedWorker>("gated", url, 7);
    let starting = begin(run_worker(&parent, gated, move |r| done.send(r).unwrap()));

    wait_for_worker_event("configured")
        .await
        .er("wait for configured worker")?;
    parent.close_now().await.er("close parent")?;
    let (error, _) = starting
        .await
        .expect_err("stopped initializer returned a worker");
    assert!(matches!(error, AktorStartError::Stopped));
    report.await.unwrap().unwrap();
    assert!(init_dropped());
    Ok(true)
}

struct CountWake(AtomicUsize);
impl Wake for CountWake {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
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
    let (worker, app) = open_worker(
        worker_setup::<GroupWorker>("sessions", url, ()),
        Duration::from_secs(1),
    )
    .await
    .er("start sessions")?;

    let wake = Arc::new(CountWake(AtomicUsize::new(0)));
    let waker = Waker::from(wake.clone());
    let (_input, mut output) = operation::latest(&worker);

    assert!(
        Pin::new(&mut output)
            .poll_next(&mut Context::from_waker(&waker))
            .is_pending()
    );

    app.close_now().await.er("close sessions")?;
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
        let (role, app) = open_role("other", url, Duration::from_secs(1))
            .await
            .er("start other")?;
        let output = other_operation(&role).await;

        app.close_now().await.er("close other")?;
        return deser_json::to_string(&output).er("encode output");
    }

    let expected = worker_setup::<ExpectedSignature>("registration", url, ());
    let opened = match open_worker(expected, Duration::from_secs(1)).await {
        Ok((_, app)) => {
            app.close_now().await.er("close registration")?;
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
    let (_storage, app) = open_worker(storage, Duration::from_secs(5))
        .await
        .er("start storage")?;

    let (failed, report) = close_report(app.close_now().await);

    Ok(Check {
        failed,
        report,
        ordinary_error: None,
    })
}

async fn group_calls(mut url: String, mode: u32) -> ErResult<Check, GroupCheckErr> {
    let audio_url = format!("{url}?other");
    let fail_cleanup = matches!(mode, 4 | 9 | 10);
    if fail_cleanup {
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

    let app = page_app(grace);
    let storage = aktor_start(&app, storage).await.er("start storage")?;
    let audio = aktor_start(&app, audio).await.er("start audio")?;

    let work = async {
        assert_eq!(other_operation(&audio).await, 17);

        match mode {
            0 => {
                let value = Portable {
                    options: vec![None, Some(None), Some(Some(7))],
                    map: BTreeMap::from([((7, "key".into()), u128::MAX)]),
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
                pending::<()>().await;
            }
            2 | 3 => {
                let reply = operation(&storage, mode).push();

                while !storage.executing() {
                    TimeoutFuture::new(1).await;
                }

                app.close_now();
                assert!(reply.now_or_never().is_none());
            }
            9 | 10 => {
                let _latest = stranded(&storage, audio_url, mode == 10).latest();
                while !storage.executing() {
                    TimeoutFuture::new(1).await;
                }

                let primary = Transport::<GroupWorker, BadInput, ()>::request(
                    &storage,
                    AktorOperation {
                        name: operation::NAME,
                        caller: Location::caller(),
                    },
                    BadInput("primary before the cut"),
                );
                assert!(primary.now_or_never().is_none());
                pending::<()>().await;
            }
            11 => {
                let _answered = operation(&storage, 11).push();
                let _next = operation(&storage, 2).push();
                pending::<()>().await;
            }
            12 | 13 => {
                let _reply = operation(&storage, mode).push();
                pending::<()>().await;
            }
            8 => {
                let _reply = bad_output(&storage).push();
                pending::<()>().await;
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
                pending::<()>().await;
            }
            _ => {}
        }
    };
    let closed = tokio::select! {
        _ = work => {
            app.close_now().await
        },
        closed = app.closed() => closed,
    };
    let (failed, report) = close_report(closed);
    assert_eq!(
        report.matches("backup folder is read only").count(),
        usize::from(fail_cleanup),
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

#[wasm_bindgen]
pub async fn panic_check(url: String, mode: String) -> String {
    let program = format!("{url}?configured&mode={mode}");
    let storage = worker_setup::<GroupWorker>("storage", &program, ());
    let started = open_worker(storage, Duration::from_secs(5)).await;

    match started {
        Err((_, report)) => report,
        Ok((storage, app)) => {
            let (call, closes) = match mode.as_str() {
                "panic_end" => (None, true),
                "panic_stop" => (Some(14), true),
                "panic_late_stop" => (Some(15), true),
                "close_itself" => (Some(16), false),
                _ => (Some(1), false),
            };
            let _reply = call.map(|call| operation(&storage, call).push());
            while call.is_some() && closes && !storage.executing() {
                TimeoutFuture::new(1).await;
            }

            if closes {
                app.close_now();
            }
            close_report(app.closed().await).1
        }
    }
}

struct ReplyWake(Notify);
impl Wake for ReplyWake {
    fn wake(self: Arc<Self>) {
        self.0.notify_one();
    }
}

#[wasm_bindgen]
pub async fn reply_check(url: String) -> Result<bool, JsValue> {
    Ok(reply(&url).await.er_report()?)
}

#[derive(Er)]
pub struct ReplyErr;
async fn reply(url: &str) -> ErResult<bool, ReplyErr> {
    let storage = worker_setup::<GroupWorker>("storage", url, ()).capacity(1);
    let (storage, app) = open_worker(storage, Duration::from_millis(300))
        .await
        .er(())?;

    let mut reply = operation(&storage, 0).push();
    assert!(reply.try_take().is_none());

    let wake = Arc::new(ReplyWake(Notify::new()));
    let waker = Waker::from(wake.clone());

    assert!(
        Pin::new(&mut reply)
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    assert!(reply.try_take().is_none());

    assert!(
        matches!(
            select(pin!(wake.0.notified()), pin!(TimeoutFuture::new(2000))).await,
            Either::Left(_)
        ),
        "try_take replaced the worker reply waker"
    );
    assert!(matches!(reply.try_take(), Some(Err(InvalidMode(0)))));

    let mut occupied = operation(&storage, 2).into_future();
    assert!((&mut occupied).now_or_never().is_none());

    let mut sending = operation(&storage, 0).into_future();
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
    let (audio, app) = open_role("audio", &format!("{url}?other"), Duration::from_millis(500))
        .await
        .er(())?;

    let storage = worker_setup::<GroupWorker>("storage", &format!("{url}?fail_setup"), ());
    let started = run_worker(&app, storage, |_| {}).await;
    let failed = started.err().unwrap().0;

    assert_eq!(other_operation(&audio).await, 17);
    app.close_now().await.er(())?;

    Ok(matches!(failed, AktorStartError::Failed(data) if data.code == 23))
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

#[wasm_bindgen]
pub async fn worker_failure_check(url: String, same_worker: bool) -> Result<bool, JsValue> {
    Ok(worker_failure(&url, same_worker).await.er_report()?)
}

#[derive(Er)]
pub struct WorkerFailureErr {
    pub same_worker: bool,
}
async fn worker_failure(url: &str, same_worker: bool) -> ErResult<bool, WorkerFailureErr> {
    let app = page_app(Duration::from_secs(1));
    let primary = worker_setup::<GroupWorker>("primary", url, ());
    let primary = aktor_start(&app, primary).await.er(same_worker)?;
    if same_worker {
        failed_call(&app, &primary, &primary).await;
        return Ok(true);
    }

    let secondary = worker_setup::<GroupWorker>("secondary", url, ());
    let secondary = aktor_start(&app, secondary).await.er(same_worker)?;
    failed_call(&app, &primary, &secondary).await;
    Ok(true)
}

async fn failed_call(
    app: &AktorApp,
    primary: &AktorWebWorker<GroupWorker>,
    draining: &AktorWebWorker<GroupWorker>,
) {
    let mut reply = operation(draining, 10).push();

    while !draining.executing() {
        TimeoutFuture::new(1).await;
    }

    let rejection = Transport::<GroupWorker, BadInput, ()>::request(
        primary,
        AktorOperation {
            name: operation::NAME,
            caller: Location::caller(),
        },
        BadInput("primary worker sentinel"),
    );
    assert!(rejection.now_or_never().is_none());
    release_gate();

    let (_, report) = app.close_now().await.unwrap_err();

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
    let (_, published) = app.closed().await.unwrap_err();
    assert_eq!(published, report);
    drop(reply);
}

thread_local! {
    static COUNTED_DECODES: Cell<usize> = const { Cell::new(0) };
}

pub struct BadInput(pub &'static str);
impl Encode for BadInput {
    type Bytes = Vec<u8>;

    fn encode_data(&self, _: &mut Writer) -> Result<(), PakError> {
        Err(PakError::new(self.0))
    }
}
impl Pak for BadInput {
    fn decode_data(_: &mut Reader<'_>) -> Result<Self, PakError> {
        Err(PakError::new("invalid input"))
    }
}

#[derive(Pak)]
#[pak(as = Result<u32, InvalidMode>)]
struct CountedOutput(Rc<Cell<usize>>);
impl From<&CountedOutput> for Result<u32, InvalidMode> {
    fn from(_: &CountedOutput) -> Self {
        Ok(0)
    }
}
impl From<Result<u32, InvalidMode>> for CountedOutput {
    fn from(_: Result<u32, InvalidMode>) -> Self {
        let count = COUNTED_DECODES.with(|count| {
            count.set(count.get() + 1);
            count.get()
        });

        Self(Rc::new(Cell::new(count)))
    }
}

#[wasm_bindgen]
pub async fn deferred_reply_check(url: String, drop_worker: bool) -> Result<bool, JsValue> {
    REJECTED_DECODES.set(0);
    COUNTED_DECODES.set(0);

    let (worker, app) = open_worker(
        worker_setup::<GroupWorker>("deferred", &url, ()),
        Duration::from_secs(5),
    )
    .await
    .unwrap();
    let completed = app.closed();
    let mut counted = Transport::<GroupWorker, (u32,), CountedOutput>::request(
        &worker,
        AktorOperation {
            name: operation::NAME,
            caller: Location::caller(),
        },
        (0_u32,),
    )
    .push();
    let mut reply = bad_output(&worker).push();
    let closing = app.close_now();
    if drop_worker {
        drop((worker, app));
    }

    let (_, published) = closing.await.unwrap_err();

    assert!(reply.try_take().is_none());
    assert!(published.contains("output refused"), "{published}");
    assert_eq!(completed.await.unwrap_err().1, published);
    assert_eq!(REJECTED_DECODES.get(), 1);
    assert_eq!(COUNTED_DECODES.get(), 1);

    assert_eq!(counted.try_take().unwrap().0.get(), 1);
    assert_eq!(COUNTED_DECODES.get(), 1);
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
    let parent = page_app(Duration::from_secs(1));
    let archive = worker_setup::<GroupWorker>("archive", url, ());
    let owner = run_worker(&parent, archive, |_| {})
        .await
        .er("run archive")?;

    if crash {
        assert!(matches!(operation(&owner, 1).await, Err(AktorRunnerEnded)));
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

async fn close_during_start(url: &str) {
    let program = format!(
        "{}?startup_gate",
        url.replace("group-worker.js", "gate-worker.js")
    );

    let writer = worker_setup::<GatedWorker>("writer", &program, 7);
    let app = page_app(Duration::from_secs(1));

    let opening = begin(aktor_start(&app, writer));
    wait_for_worker_event("configured").await.er_unwrap();
    drop(opening);
    app.close_now().await.unwrap();
    assert!(init_dropped());
}

async fn drain_queued(url: &str, fail_output: bool) {
    let program = format!(
        "{}?configured",
        url.replace("group-worker.js", "gate-worker.js")
    );
    let storage = worker_setup::<GroupWorker>("storage", &program, ());

    let (storage, app) = open_worker(storage, Duration::from_secs(1)).await.unwrap();

    let running = operation(&storage, 4).push();
    let rejected = fail_output.then(|| bad_output(&storage).push());
    let queued = operation(&storage, 7).push();

    let stopping = app.close_now();
    assert!(app.closed().now_or_never().is_none());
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
    let parent = page_app(Duration::from_secs(1));

    let setup = worker_setup::<GroupWorker>;
    let configured = format!("{url}?configured");
    for during_call in [false, true] {
        let archive = setup("archive", &configured, ());
        let started = run_worker(&parent, archive, |_| {}).await.unwrap();

        if during_call {
            let (input, mut results) = operation(&started, 7).latest();
            assert_eq!(results.next().await, Some(Ok(Ok(7))));

            let (quiet, mut closed) = operation::latest(&started);
            drop(quiet);

            let call = async { operation(&started, 1).await };
            let (call, latest) = futures_util::join!(call, results.next());
            assert_eq!(call, Err(AktorRunnerEnded));
            assert_eq!(latest, Some(Err(AktorRunnerEnded)));
            assert_eq!(closed.next().await, None);
            drop(input);

            let (late, mut refused) = operation::latest(&started);
            late.send(7);
            drop(late);
            assert_eq!(refused.next().await, Some(Err(AktorRunnerEnded)));
        } else {
            fail_transport();
        }
        assert!(started.close_now().await.is_err());
    }

    let [earlier, later] =
        ["earlier", "later"].map(|name| setup(name, &configured, ()).capacity(1));
    let runner = aktor_runner(AktorRunnerSetup::InApp {
        app: &parent,
        on_close: AktorOnClose::Return,
    });
    let earlier = aktor_start(&runner, earlier).await.unwrap();
    let later = aktor_start(&runner, later).await.unwrap();

    let mut admitted = operation(&earlier, 2).into_future();
    assert!((&mut admitted).now_or_never().is_none());

    let later_call = operation(&later, 2).push();
    let mut waiting = pin!(async { operation(&earlier, 9).await });
    assert!(waiting.as_mut().now_or_never().is_none());

    let (admitted, waiting, _, closed) =
        futures_util::join!(admitted, waiting, later_call, runner.close_now());
    assert_eq!(admitted, Err(AktorRunnerEnded));
    assert_eq!(waiting, Err(AktorRunnerEnded));
    let report = format!("{closed:?}");
    assert!(
        report.contains("earlier, later ran out of time"),
        "{report}"
    );

    for (query, expected) in [
        ("interval", "ZeroInterval"),
        ("crash", "entered worker initializer"),
    ] {
        let program = format!("{configured}&mode={query}");
        let failed = run_worker(&parent, setup(query, &program, ()), |_| {}).await;
        let (_, report) = failed.err().unwrap();
        assert!(report.contains(expected), "{report}");
    }

    break_post();
    let posting = setup("initialize post", &configured, ());
    let failed = run_worker(&parent, posting, |_| {}).await;
    restore_post();
    let (error, _) = failed.err().unwrap();
    assert!(matches!(error, AktorStartError::NeverRan));

    let missing = setup("unavailable", "/missing-worker.js", ());
    let (_, failed) = aktor_start(&parent, missing)
        .await
        .expect_err("missing worker passed startup");
    assert!(failed.contains("/missing-worker.js"), "{failed}");

    let turso = setup("turso", &format!("{configured}&mode=end"), ());
    let (_turso, app) = open_worker(turso, Duration::from_millis(300))
        .await
        .er(())?;
    let (_, report) = app.close_now().await.unwrap_err();
    assert!(report.contains("thrown inside end"), "{report}");

    close_during_start(url).await;
    drain_queued(url, false).await;
    drain_queued(url, true).await;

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
    let preflight = worker_setup::<WrongDataWorker>("preflight", url, ());
    let app = page_app(Duration::from_secs(1));
    let opening = begin(aktor_start(&app, preflight));
    if startup {
        wait_for_worker_event("configured")
            .await
            .er("configured event")?;
        drop(opening);
        app.close_now().await.er("cancelled cleanup")?;
        return Ok(shutdown_started() && transport_released());
    }

    let Err((error, report)) = opening.await else {
        er_bail!("a worker with the wrong build started");
    };
    Ok(matches!(error, AktorStartError::NeverRan) && report.contains("WorkerCause::Build"))
}
