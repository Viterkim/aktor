use super::options;
use aktor::{
    AktorData, AktorHooks, AktorReady, AktorServe, AktorWorkerContract,
    data::{DataError, Reader, Writer},
    dispatch::DataCodec,
    worker::{self, Options},
};
use er::*;
use futures_util::FutureExt;
use serde::Serialize;
use std::{
    cell::{Cell, RefCell},
    future::Future,
    rc::Rc,
    time::Duration,
};
use wasm_bindgen::prelude::*;

thread_local! { static CLOSING: RefCell<Option<aktor::AktorStarted<worker::Worker<GroupWorker>, aktor::AktorGroup>>> = const { RefCell::new(None) }; }

#[wasm_bindgen(inline_js = r#"
export function crash_initializer() {
    setTimeout(() => { throw new Error('entered worker initializer'); }, 0);
}

export function gate() {
    return globalThis.aktorGate;
}

export function fail_gate() {
    return new Promise(() => {
        globalThis.aktorGate.then(() => {
            setTimeout(() => { throw new Error('secondary worker sentinel'); }, 0);
        });
    });
}

export function release_gate() {
    globalThis.aktorGateRelease();
}

export function cleanup_gate() {
    return globalThis.aktorCleanupGate ? globalThis.aktorGate : Promise.resolve();
}

export function note_cleanup() {
    if (globalThis.aktorCleanupGate !== undefined) postMessage({ proof: 'cleanup' });
}

export function note_init_drop() {
    postMessage({ proof: 'init_drop' });
}

export function init_dropped() {
    return globalThis.proofWorkers.at(-1).proofEvents.includes('init_drop');
}

export function note_configured() {
    postMessage({ proof: 'configured' });
}

export function proof_event(name) {
    return globalThis.proofWorkers.at(-1).waitForProof(name);
}

export function fail_transport() {
    globalThis.proofWorkers.at(-1).dispatchEvent(new ErrorEvent('error', { message: 'transport probe' }));
}

export function retained_owner() {
    const worker = globalThis.proofWorkers.at(-1);
    return worker.proofTerminated !== true && !worker.proofEvents.includes('retained_drop');
}

export function note_retained_drop() {
    postMessage({ proof: 'retained_drop' });
}

export function transport_released() {
    const worker = globalThis.proofWorkers.at(-1);
    return worker.onmessage === null && worker.onerror === null;
}

export function shutdown_started() {
    const worker = globalThis.proofWorkers.at(-1);
    return worker.proofTerminated === true || worker.proofShutdowns > 0;
}

export function release_worker() {
    globalThis.proofWorkers.at(-1).postMessage('release');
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

export function break_worker_posts(count) {
    const post = globalThis.postMessage;
    let attempts = 0;
    globalThis.postMessage = function() {
        attempts++;
        if (attempts === count) globalThis.postMessage = post;
        throw new Error('cleanup notification failed at post ' + attempts);
    };
}
"#)]
extern "C" {
    fn crash_initializer();
    fn gate() -> js_sys::Promise;
    fn fail_gate() -> js_sys::Promise;
    fn release_gate();
    fn cleanup_gate() -> js_sys::Promise;
    fn note_cleanup();
    fn note_init_drop();
    fn init_dropped() -> bool;
    pub fn note_configured();
    pub fn proof_event(name: &str) -> js_sys::Promise;
    pub fn fail_transport();
    fn release_worker();
    fn retained_owner() -> bool;
    fn note_retained_drop();
    fn transport_released() -> bool;
    pub fn shutdown_started() -> bool;
    fn break_post();
    fn restore_post();
    fn break_worker_posts(count: u32);
}

struct ClosingInput;
impl AktorData for ClosingInput {
    fn encode_data(&self, writer: &mut Writer) -> Result<(), DataError> {
        let worker = CLOSING.with(|worker| worker.borrow_mut().take()).unwrap();
        worker.close_now();
        writer.write(&7u32)
    }

    fn decode_data(reader: &mut Reader<'_>) -> Result<Self, DataError> {
        let _: u32 = reader.read()?;
        Ok(Self)
    }
}

#[wasm_bindgen]
pub async fn serialization_shutdown_check(url: String) -> Result<bool, JsValue> {
    use aktor::{dispatch::Transport, operation::Operation};

    let (actors, _) = aktor::aktor_start(aktor::AktorSetup {
        actors: crate::worker_setup::<GroupWorker>("serialization shutdown", &url, (), options()),
        grace: std::time::Duration::from_secs(5),
        on_close: |_| {},
    })
    .await
    .map_err(|(_, report)| JsValue::from_str(&report))?;
    let worker = actors.clone();

    assert_eq!(worker.outstanding(), (0, 0));
    CLOSING.with(|stored| *stored.borrow_mut() = Some(actors.clone()));

    let request = <&worker::Worker<GroupWorker> as Transport<
        u32,
        ClosingInput,
        Result<u32, InvalidMode>,
        (),
        DataCodec,
    >>::request(
        &worker,
        Operation {
            name: operation::NAME,
            caller: std::panic::Location::caller(),
        },
        ClosingInput,
    );

    let mut sending = Box::pin(request.send());
    let admitted = sending.as_mut().now_or_never();
    if let Some(reply) = admitted {
        assert_eq!(reply.await, Ok(7));
    }
    actors.wait_until_closed().await.into_result().unwrap();
    assert_eq!(worker.outstanding(), (0, 0));
    actors.close_now();
    let report = actors.wait_until_closed().await;
    assert!(!report.failed());

    let (actors, _) = aktor::aktor_start(aktor::AktorSetup {
        actors: crate::worker_setup::<GroupWorker>("posting failure", &url, (), options()),
        grace: std::time::Duration::from_secs(5),
        on_close: |_| {},
    })
    .await
    .map_err(|(_, report)| JsValue::from_str(&report))?;
    let worker = actors.clone();

    break_post();
    let committed = operation(&worker, 0).send().now_or_never();
    restore_post();
    let reply = committed.expect("posting failure happens after admission");
    assert!(reply.now_or_never().is_none());
    assert!(actors.wait_until_closed().await.failed());

    let (actors, _) = aktor::aktor_start(aktor::AktorSetup {
        actors: crate::worker_setup::<GroupWorker>("explicit termination", &url, (), options()),
        grace: std::time::Duration::from_secs(5),
        on_close: |_| {},
    })
    .await
    .map_err(|(_, report)| JsValue::from_str(&report))?;
    fail_transport();

    let report = actors.wait_until_closed().await;
    assert!(report.failed(), "{report}");

    Ok(true)
}

#[derive(Clone, PartialEq, Eq, AktorData, Er)]
struct InvalidMode(u32);

#[aktor::aktor(latest)]
async fn operation(_: &u32, mode: u32) -> Result<u32, InvalidMode> {
    match mode {
        0 => Err(InvalidMode(0)),
        1 => panic!("group worker died"),
        2 => core::future::pending().await,
        3 => {
            gloo_timers::future::TimeoutFuture::new(30).await;
            panic!("crashed during shutdown");
        }
        4 | 5 => {
            wasm_bindgen_futures::JsFuture::from(gate()).await.unwrap();

            if mode == 5 {
                panic!("gated worker crashed");
            }

            Ok(mode)
        }
        9 => panic!("unadmitted request executed"),
        10 => {
            wasm_bindgen_futures::JsFuture::from(fail_gate())
                .await
                .unwrap();
            Ok(mode)
        }
        _ => Ok(mode),
    }
}

#[aktor::aktor(latest)]
async fn stranded(_: &u32, url: String, break_post: bool) -> u32 {
    let (role_app, _) = aktor::aktor_start(aktor::AktorSetup {
        actors: group_setup::<RoleWorker>("role-app", &url),
        on_close: |_| {},
        grace: Duration::from_secs(1),
    })
    .await
    .unwrap();
    role_app.close_now();
    role_app.wait_until_closed().await.into_result().unwrap();

    if break_post {
        break_worker_posts(1);
    }
    other_operation(&*role_app).await
}

#[derive(Debug, Clone, PartialEq, AktorData)]
enum Choice {
    Text { text: String },
    Number(u64),
}

#[derive(Debug, Clone, PartialEq, AktorData)]
struct Portable {
    options: Vec<Option<Option<u8>>>,
    map: std::collections::BTreeMap<(u32, String), u128>,
    choice: Vec<Choice>,
    limits: (i128, u128),
    invalid: Option<RejectedInput>,
}

#[derive(Debug, Clone, PartialEq)]
struct RejectedInput;

#[derive(Er)]
struct ReadInputErr;

impl AktorData for RejectedInput {
    fn encode_data(&self, _: &mut Writer) -> Result<(), DataError> {
        Ok(())
    }

    fn decode_data(_: &mut Reader<'_>) -> Result<Self, DataError> {
        Err(er_new!(ReadInputErr, "input refused").er_split().into())
    }
}

struct RejectedOutput;
impl AktorData for RejectedOutput {
    fn encode_data(&self, _: &mut Writer) -> Result<(), DataError> {
        Ok(())
    }

    fn decode_data(_: &mut Reader<'_>) -> Result<Self, DataError> {
        REJECTED_DECODES.with(|count| count.set(count.get() + 1));
        Err(DataError::new("output refused"))
    }
}

#[aktor::aktor]
async fn bad_output(_: &u32) -> RejectedOutput {
    RejectedOutput
}

#[derive(Debug)]
struct BrokenData;
impl AktorData for BrokenData {
    fn encode_data(&self, _: &mut Writer) -> Result<(), DataError> {
        Err(DataError::new("cleanup data refused"))
    }

    fn decode_data(_: &mut Reader<'_>) -> Result<Self, DataError> {
        Ok(Self)
    }
}

#[aktor::aktor]
async fn roundtrip(_: &u32, value: Portable) -> Portable {
    value
}

#[derive(serde::Serialize, Debug, PartialEq, aktor::AktorData)]
pub(super) struct CleanupData {
    code: u32,
    option: Option<Option<u8>>,
}

struct Other;

#[aktor::aktor(role = Other)]
async fn other_operation(state: &u32) -> u32 {
    *state
}

#[wasm_bindgen]
pub async fn closure_check(
    url: String,
    bytes: bool,
    cleanup: bool,
    crash: bool,
) -> Result<bool, JsValue> {
    let (actors, _) = aktor::aktor_start(aktor::AktorSetup {
        actors: crate::worker_setup::<GroupWorker>(
            "gated",
            &url,
            (),
            Options {
                capacity: if bytes { 2 } else { 1 },
                max_outstanding_bytes: if bytes {
                    1
                } else {
                    options().max_outstanding_bytes
                },
            },
        ),
        grace: Duration::from_secs(2),
        on_close: |_| {},
    })
    .await
    .unwrap();
    let worker = actors.clone();

    let mut reply = Some(
        operation(
            &worker,
            if cleanup {
                7
            } else if crash {
                5
            } else {
                4
            },
        )
        .send()
        .await,
    );

    if cleanup {
        assert_eq!(reply.take().unwrap().await, Ok(7));
    } else {
        while !worker.executing() {
            gloo_timers::future::TimeoutFuture::new(0).await;
        }
    }

    let mut blocked = Box::pin(operation(&worker, 9).into_future());

    if !cleanup {
        assert!(blocked.as_mut().now_or_never().is_none());
    }

    let closing = actors.wait_until_closed();

    actors.close_now();
    let stopping = actors.wait_until_closed();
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
        assert_eq!(reply.take().unwrap().await, Ok(4));
    }

    drop(reply);

    let report = stopping.await;

    if prematurely_finished {
        return Err(JsValue::from_str("blocked admission terminated the worker"));
    }

    if result.failed() != crash {
        return Err(JsValue::from_str(&format!(
            "closure bytes={bytes} cleanup={cleanup} crash={crash}: {result:?}\n{report}"
        )));
    }
    assert_eq!(report.failed(), crash, "{report}");
    Ok(true)
}

#[wasm_bindgen]
pub async fn cancel_startup_check(url: String) -> Result<bool, JsValue> {
    let (closed, finished) = tokio::sync::oneshot::channel();
    let starting = aktor::aktor_start(aktor::AktorSetup {
        actors: group_setup::<GroupWorker>("cancel startup", &url),
        grace: Duration::from_secs(1),
        on_close: move |report| closed.send(report).unwrap(),
    });
    let mut opening = Box::pin(starting);
    let pending = opening.as_mut().now_or_never().is_none();

    drop(opening);
    assert!(pending);
    assert!(!finished.await.unwrap().failed());
    assert!(transport_released());
    Ok(true)
}

struct GatedWorker;
impl AktorWorkerContract for GatedWorker {
    type State = u32;
    type Role = ();
    type Config = u32;
    type Ready = ();
    type StartError = CleanupData;
    type EndError = CleanupData;
}

struct PendingInit;

impl Drop for PendingInit {
    fn drop(&mut self) {
        note_init_drop();
    }
}

#[wasm_bindgen]
pub async fn start_unready_worker() -> Result<(), JsValue> {
    worker::serve_setup::<GatedWorker>(options(), |state| {
        let start = async move || {
            let _pending = PendingInit;
            note_configured();
            wasm_bindgen_futures::JsFuture::from(gate()).await.unwrap();
            Ok::<_, (CleanupData, String)>(state)
        };
        AktorServe {
            start: aktor::AktorStart::Try(start),
            end: (),
            hooks: AktorHooks::NONE,
        }
    })
    .await?;

    Ok(())
}

#[wasm_bindgen]
pub async fn cancel_configured_check(url: String) -> Result<bool, JsValue> {
    let (parent, _) = aktor::aktor_start(aktor::AktorSetup {
        actors: (),
        grace: Duration::from_secs(1),
        on_close: |_| {},
    })
    .await
    .map_err(|(_, report)| JsValue::from_str(&report))?;
    let (done, report) = tokio::sync::oneshot::channel();
    let starting = aktor::aktor_run(
        &parent,
        aktor::AktorRunnerSetup {
            actors: crate::worker_setup::<GatedWorker>("gated", &url, 7, options()),
            grace: Duration::from_secs(1),
            on_close: move |r| done.send(r).unwrap(),
        },
    );

    wasm_bindgen_futures::JsFuture::from(proof_event("configured")).await?;
    parent.close_now();
    let stopped = parent.wait_until_closed().await;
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

    let (group, _) = aktor::aktor_start(aktor::AktorSetup {
        actors: group_setup::<GroupWorker>("sessions", &url),
        grace: std::time::Duration::from_secs(1),
        on_close: |_| {},
    })
    .await
    .map_err(|(_, report)| JsValue::from_str(&report))?;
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
    group.close_now();
    group
        .wait_until_closed()
        .await
        .into_result()
        .map_err(|(_, report)| JsValue::from_str(&report))?;
    group.close_now();
    assert!(!group.wait_until_closed().await.failed());
    Ok(wake.0.load(Ordering::Relaxed) > 0)
}

struct RoleWorker;
impl AktorWorkerContract for RoleWorker {
    type State = u32;
    type Role = Other;
    type Config = ();
    type Ready = ();
    type StartError = ();
    type EndError = ();
}

struct BrokenWorker;
impl AktorWorkerContract for BrokenWorker {
    type State = u32;
    type Role = ();
    type Config = ();
    type Ready = ();
    type StartError = BrokenData;
    type EndError = BrokenData;
}

struct WrongDataWorker;
impl AktorWorkerContract for WrongDataWorker {
    type State = u32;
    type Role = ();
    type Config = ();
    type Ready = ();
    type StartError = String;
    type EndError = String;
}

#[wasm_bindgen]
pub async fn start_group_worker(
    fail_cleanup: bool,
    wrong_data: bool,
    fail_data: bool,
) -> Result<(), JsValue> {
    let result = if fail_data {
        worker::serve_setup::<BrokenWorker>(options(), |()| AktorServe {
            start: aktor::AktorStart::Ready(async || 0u32),
            end: async |_| Err((BrokenData, String::from("backup folder is read only"))),
            hooks: AktorHooks::NONE,
        })
        .await
    } else if wrong_data {
        worker::serve_setup::<WrongDataWorker>(options(), |()| AktorServe {
            start: aktor::AktorStart::Ready(async || 0u32),
            end: async |_| {
                Err((
                    String::from("unexpected data type"),
                    String::from("backup folder is read only"),
                ))
            },
            hooks: AktorHooks::NONE,
        })
        .await
    } else {
        worker::serve_setup::<GroupWorker>(options(), |()| AktorServe {
            start: aktor::AktorStart::Ready(async || 0u32),
            end: async move |_| {
                note_cleanup();
                wasm_bindgen_futures::JsFuture::from(cleanup_gate())
                    .await
                    .unwrap();
                if fail_cleanup {
                    Err((
                        CleanupData {
                            code: 17,
                            option: Some(None),
                        },
                        String::from("Flush settings\n  backup folder is read only"),
                    ))
                } else {
                    Ok(())
                }
            },
            hooks: AktorHooks::NONE,
        })
        .await
    };
    result?;

    Ok(())
}

#[wasm_bindgen]
pub async fn start_role_worker() -> Result<(), JsValue> {
    worker::serve_setup::<RoleWorker>(options(), |()| AktorServe {
        start: aktor::AktorStart::Ready(async || 17u32),
        end: (),
        hooks: AktorHooks::NONE,
    })
    .await?;

    Ok(())
}

#[wasm_bindgen]
pub async fn registration_check(url: String, other: bool) -> Result<String, JsValue> {
    if other {
        let (group, _) = aktor::aktor_start(aktor::AktorSetup {
            actors: crate::worker_setup::<RoleWorker>("other", &url, (), options()),
            grace: std::time::Duration::from_secs(1),
            on_close: |_| {},
        })
        .await
        .map_err(|(_, report)| JsValue::from_str(&report))?;
        let actor = group.clone();

        let output = other_operation(&actor).await;

        group.close_now();
        group
            .wait_until_closed()
            .await
            .into_result()
            .map_err(|(_, report)| JsValue::from_str(&report))?;
        group.close_now();
        assert!(!group.wait_until_closed().await.failed());
        return serde_json::to_string(&output)
            .map_err(|error| JsValue::from_str(&error.to_string()));
    }

    let opened = match aktor::aktor_start(aktor::AktorSetup {
        actors: group_setup::<GroupWorker>("registration", &url),
        grace: std::time::Duration::from_secs(1),
        on_close: |_| {},
    })
    .await
    {
        Ok((group, opened)) => {
            group.close_now();
            assert!(!group.wait_until_closed().await.failed());
            Ok(opened)
        }
        Err(error) => Err(error),
    };
    let result = crate::browser::startup(opened, |error| serde_json::json!(error));
    serde_json::to_string(&result).map_err(|error| JsValue::from_str(&error.to_string()))
}

#[derive(Serialize)]
struct Check {
    failed: bool,
    report: String,
    hook_count: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    ordinary_error: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    deferred_reply_safe: Option<bool>,
}

#[wasm_bindgen]
pub async fn group_check(url: String, mode: u32) -> Result<String, JsValue> {
    if mode == 7 {
        group_check_with::<BrokenWorker>(url, mode).await
    } else {
        group_check_with::<GroupWorker>(url, mode).await
    }
}

async fn group_check_with<C>(url: String, mode: u32) -> Result<String, JsValue>
where
    C: AktorWorkerContract<State = u32, Role = (), Ready = (), Config = ()>,
{
    let (notified, callback) = tokio::sync::oneshot::channel();
    let ordinary_error = Rc::new(Cell::new(false));
    let query_error = ordinary_error.clone();
    let deferred = Rc::new(RefCell::new(None));
    let saved_reply = deferred.clone();
    let grace = Duration::from_millis(if mode >= 9 { 2000 } else { 300 });
    let storage_url = match mode {
        4 | 9 | 10 => format!("{url}?fail_cleanup=true"),
        6 => format!("{url}?wrong_data=true"),
        7 => format!("{url}?fail_data=true"),
        _ => url.clone(),
    };

    let started = aktor::aktor_start(aktor::AktorSetup {
        actors: (
            crate::worker_setup::<C>("storage", &storage_url, (), options()),
            crate::worker_setup::<RoleWorker>("audio", &format!("{url}?other"), (), options()),
        ),
        grace,
        on_close: move |_| notified.send(()).unwrap(),
    })
    .await;
    let (group, _) = match started {
        Ok(started) => started,
        Err((_, report)) if mode == 6 => {
            return serde_json::to_string(&Check {
                failed: true,
                report,
                hook_count: usize::from(callback.await.is_ok()),
                ordinary_error: None,
                deferred_reply_safe: None,
            })
            .map_err(|error| JsValue::from_str(&error.to_string()));
        }
        Err((_, report)) => return Err(JsValue::from_str(&report)),
    };
    let (storage, audio) = (group.0.clone(), group.1.clone());
    let control = &group;
    let work = async move {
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
                query_error.set(matches!(operation(&storage, 0).await, Err(InvalidMode(0))));
            }
            1 => {
                *saved_reply.borrow_mut() = Some(operation(&storage, 1).send().await);
                core::future::pending::<()>().await;
            }
            2 | 3 => {
                let reply = operation(&storage, mode).send().await;

                while !storage.executing() {
                    gloo_timers::future::TimeoutFuture::new(1).await;
                }

                control.close_now();
                control.close_now();
                assert!(reply.now_or_never().is_none());
            }
            9 | 10 => {
                let latest = stranded(&storage, format!("{url}?other"), mode == 10).latest();
                while !storage.executing() {
                    gloo_timers::future::TimeoutFuture::new(1).await;
                }

                let primary = aktor::dispatch::Transport::<u32, BadInput, ()>::request(
                    &storage,
                    aktor::operation::Operation {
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
                let mut reply = bad_output(&storage).send().await;

                assert!(control.wait_until_closed().await.failed());
                assert!(reply.try_take().is_none());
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

                drop(roundtrip(&storage, value).send().await);
                core::future::pending::<()>().await;
            }
            _ => {}
        }
    };
    let report = tokio::select! {
        _ = work => {
            group.close_now();
            group.wait_until_closed().await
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

    let deferred_reply_safe = if let Some(mut reply) = deferred.borrow_mut().take() {
        reply.try_take().is_none()
    } else {
        true
    };

    serde_json::to_string(&Check {
        failed: report.failed(),
        report: report.to_string(),
        hook_count: {
            callback.await.unwrap();
            1
        },
        ordinary_error: Some(ordinary_error.get()),
        deferred_reply_safe: Some(deferred_reply_safe),
    })
    .map_err(|error| JsValue::from_str(&error.to_string()))
}

#[wasm_bindgen]
pub async fn group_listener_check(url: String) -> Result<bool, JsValue> {
    let (notified, callback) = tokio::sync::oneshot::channel();
    let (actors, _) = aktor::aktor_start(aktor::AktorSetup {
        actors: (
            crate::worker_setup::<GroupWorker>(
                "storage",
                &url,
                (),
                Options {
                    capacity: 1,
                    ..options()
                },
            ),
            crate::worker_setup::<RoleWorker>("audio", &format!("{url}?other"), (), options()),
            aktor::AktorNew {
                name: "audio reader".into(),
                kind: aktor::AktorKind::BrowserLocal,
                start: aktor::AktorStart::Ready(async |audio: worker::Worker<RoleWorker>| {
                    assert_eq!(other_operation(&audio).await, 17);
                }),
                end: (),
                hooks: AktorHooks::NONE,
                capacity: 1,
            },
        ),
        grace: Duration::from_millis(300),
        on_close: move |_| notified.send(()).unwrap(),
    })
    .await
    .unwrap();
    let (storage, audio) = (actors.0.clone(), actors.1.clone());
    let mut reply = operation(&storage, 0).send().await;
    let ordinary_error = loop {
        if let Some(result) = reply.try_take() {
            break matches!(result, Err(InvalidMode(0)));
        }

        gloo_timers::future::TimeoutFuture::new(1).await;
    };

    assert!(reply.try_take().is_none());

    let mut pending = operation(&storage, 0).send().await;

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

    let occupied = operation(&storage, 2).send().await;
    let mut sending = Box::pin(operation(&storage, 0).send());
    let mut context = std::task::Context::from_waker(std::task::Waker::noop());

    assert!(sending.as_mut().poll(&mut context).is_pending());
    actors.close_now();

    assert!(sending.as_mut().now_or_never().is_none());

    drop(sending);
    drop(occupied);

    let report = actors.wait_until_closed().await;
    callback.await.unwrap();
    assert_eq!(
        actors.wait_until_closed().await.to_string(),
        report.to_string()
    );

    let (plain, _) = aktor::aktor_start(aktor::AktorSetup {
        actors: crate::worker_setup::<RoleWorker>("audio", &format!("{url}?other"), (), options()),
        grace: std::time::Duration::from_secs(5),
        on_close: |_| {},
    })
    .await
    .map_err(|(_, report)| JsValue::from_str(&report))?;
    let _audio = plain.clone();
    let closing = plain.wait_until_closed();
    plain.close_now();
    let shutdown = plain.wait_until_closed();

    assert!(!closing.await.failed());
    assert!(!shutdown.await.failed());

    Ok(ordinary_error && report.failed() && report.to_string().contains("storage"))
}

#[wasm_bindgen]
pub async fn group_startup_check(url: String, mode: u32) -> Result<bool, JsValue> {
    let (notified, mut callback) = tokio::sync::oneshot::channel();

    let (actors, _) = aktor::aktor_start(aktor::AktorSetup {
        actors: crate::worker_setup::<RoleWorker>("audio", &format!("{url}?other"), (), options()),
        grace: Duration::from_millis(500),
        on_close: async move |_| {
            notified.send(()).unwrap();
        },
    })
    .await
    .map_err(|(_, report)| JsValue::from_str(&report))?;
    let audio = actors.clone();

    let mut storage_options = options();

    if mode == 0 {
        storage_options.capacity = usize::MAX;
    }

    let storage_url = match mode {
        1 => format!("{url}?fail_setup"),
        2 => format!("{url}?wrong_data=true"),
        _ => url,
    };

    let (observe, closed) = tokio::sync::oneshot::channel();
    let spawned = aktor::aktor_run(
        &audio,
        aktor::AktorRunnerSetup {
            actors: runner_worker("storage", &storage_url, storage_options),
            grace: Duration::from_millis(500),
            on_close: move |report| observe.send(report).unwrap(),
        },
    );
    let (failed, report) = spawned.await.err().unwrap();

    assert!(matches!(
        callback.try_recv(),
        Err(tokio::sync::oneshot::error::TryRecvError::Empty)
    ));
    assert_eq!(other_operation(&audio).await, 17);

    let typed_data = mode != 1
        || matches!(&failed, aktor::AktorStartError::Initializer { error: data, .. } if data.code == 23);
    actors.close_now();
    let stopped = actors.wait_until_closed().await;
    callback.await.unwrap();

    let incompatible = mode != 2 || report.contains("WorkerCause::Build");
    Ok(typed_data
        && incompatible
        && !report.is_empty()
        && !stopped.failed()
        && closed.await.is_err())
}

struct Empty;
struct Signature;
#[aktor::aktor(role = Signature)]
async fn signature(_: &u32, _: u64) -> u32 {
    17
}

impl AktorWorkerContract for Empty {
    type State = u32;
    type Role = Empty;
    type Config = ();
    type Ready = ();
    type StartError = ();
    type EndError = ();
}

impl AktorWorkerContract for Signature {
    type State = u32;
    type Role = Signature;
    type Config = ();
    type Ready = ();
    type StartError = ();
    type EndError = ();
}

#[wasm_bindgen]
pub async fn start_registration_worker(signature: bool) -> Result<(), JsValue> {
    async fn serve<
        C: AktorWorkerContract<
                State = u32,
                Role = R,
                Ready = (),
                Config = (),
                StartError = (),
                EndError = (),
            >,
        R,
    >() -> Result<(), String> {
        worker::serve_setup::<C>(options(), |()| AktorServe {
            start: aktor::AktorStart::Ready(async || 0u32),
            end: (),
            hooks: AktorHooks::NONE,
        })
        .await
    }
    let result = if signature {
        serve::<Signature, _>().await
    } else {
        serve::<Empty, _>().await
    };
    result?;

    Ok(())
}

#[wasm_bindgen]
pub async fn typed_setup_failed() -> Result<(), JsValue> {
    worker::serve_setup::<GroupWorker>(options(), |()| AktorServe {
        start: aktor::AktorStart::Try(async || {
            Err::<u32, _>((
                CleanupData {
                    code: 23,
                    option: Some(None),
                },
                String::from("could not open storage"),
            ))
        }),
        end: (),
        hooks: AktorHooks::NONE,
    })
    .await?;

    Ok(())
}

#[wasm_bindgen]
pub async fn typed_setup_check(url: String) -> Result<bool, JsValue> {
    let (error, report) = aktor::aktor_start(aktor::AktorSetup {
        actors: group_setup::<GroupWorker>("registration", &url),
        grace: std::time::Duration::from_secs(1),
        on_close: |_| {},
    })
    .await
    .err()
    .unwrap();
    assert!(report.contains("could not open storage"));
    Ok(
        matches!(error, aktor::AktorStartError::Initializer { error: data, .. } if data.code == 23 && data.option == Some(None)),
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

pub(super) struct GroupWorker;
impl AktorWorkerContract for GroupWorker {
    type State = u32;
    type Role = ();
    type Config = ();
    type Ready = ();
    type StartError = CleanupData;
    type EndError = CleanupData;
}

#[wasm_bindgen]
pub async fn start_group_setup_worker(mode: String) -> Result<(), JsValue> {
    let mut transport = options();
    if mode == "limits" {
        transport.capacity = usize::MAX;
    }

    let mut hooks = aktor::AktorHooks::NONE;
    if mode == "interval" {
        hooks.intervals.push(aktor::AktorInterval::new(
            Duration::ZERO,
            async |_: &mut u32| {},
        ));
    }
    worker::serve_setup::<GroupWorker>(transport, move |()| AktorServe {
        start: aktor::AktorStart::Try(async move || {
            if mode == "crash" {
                crash_initializer();
                core::future::pending::<()>().await;
            }
            if mode == "typed_error" {
                return Err((
                    CleanupData {
                        code: 42,
                        option: Some(None),
                    },
                    String::from("wrong storage key"),
                ));
            }
            Ok::<u32, (CleanupData, String)>(0_u32)
        }),
        end: (),
        hooks,
    })
    .await?;

    Ok(())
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
    let primary = managed_worker("primary", &url, prepared);
    if same_worker {
        let (app, _) = aktor::aktor_start(aktor::AktorSetup {
            actors: primary,
            grace: Duration::from_millis(100),
            on_close: |_| {},
        })
        .await
        .unwrap();
        return failed_call(&app, &app, &app).await;
    }

    let (app, _) = aktor::aktor_start(aktor::AktorSetup {
        actors: (primary, managed_worker("secondary", &url, prepared)),
        grace: Duration::from_millis(100),
        on_close: |_| {},
    })
    .await
    .unwrap();
    failed_call(&app, &app.0, &app.1).await
}

async fn failed_call<H>(
    group: &aktor::AktorStarted<H, aktor::AktorGroup>,
    primary: &worker::Worker<GroupWorker>,
    draining: &worker::Worker<GroupWorker>,
) -> Result<bool, JsValue> {
    let mut reply = operation(draining, 10).send().await;

    while !draining.executing() {
        gloo_timers::future::TimeoutFuture::new(1).await;
    }

    let rejection = aktor::dispatch::Transport::<u32, BadInput, ()>::request(
        primary,
        aktor::operation::Operation {
            name: operation::NAME,
            caller: core::panic::Location::caller(),
        },
        BadInput("primary worker sentinel"),
    );
    assert!(rejection.now_or_never().is_none());
    release_gate();

    group.close_now();
    let report = group.wait_until_closed().await;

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
    Ok(true)
}

thread_local! {
    static REJECTED_DECODES: Cell<usize> = const { Cell::new(0) };
    static COUNTED_DECODES: Cell<usize> = const { Cell::new(0) };
}

pub(crate) struct BadInput(pub &'static str);
impl AktorData for BadInput {
    fn encode_data(&self, _: &mut Writer) -> Result<(), DataError> {
        Err(DataError::new(self.0))
    }

    fn decode_data(_: &mut Reader<'_>) -> Result<Self, DataError> {
        Err(DataError::new("invalid input"))
    }
}

struct CountedOutput(Rc<Cell<usize>>);
impl AktorData for CountedOutput {
    fn encode_data(&self, _: &mut Writer) -> Result<(), DataError> {
        Err(DataError::new("decode only probe"))
    }

    fn decode_data(reader: &mut Reader<'_>) -> Result<Self, DataError> {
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

    let (group, _) = aktor::aktor_start(aktor::AktorSetup {
        actors: crate::worker_setup::<GroupWorker>("deferred", &url, (), options()),
        grace: std::time::Duration::from_secs(5),
        on_close: |_| {},
    })
    .await
    .unwrap();
    let worker = group.clone();
    let completed = group.wait_until_closed();
    let mut counted = aktor::dispatch::Transport::<u32, (u32,), CountedOutput>::request(
        &worker,
        aktor::operation::Operation {
            name: operation::NAME,
            caller: core::panic::Location::caller(),
        },
        (0_u32,),
    )
    .send()
    .await;
    let mut reply = bad_output(&worker).send().await;
    let retained = if drop_worker {
        None
    } else {
        Some(worker.clone())
    };
    drop(worker);

    group.close_now();
    let published = group.wait_until_closed().await;
    assert!(published.failed(), "{published}");

    assert!(reply.try_take().is_none());
    assert!(published.to_string().contains("output refused"));
    assert_eq!(completed.await.to_string(), published.to_string());
    assert_eq!(REJECTED_DECODES.with(Cell::get), 1);
    assert_eq!(COUNTED_DECODES.with(Cell::get), 1);
    assert_eq!(counted.try_take().unwrap().0.get(), 1);
    assert_eq!(COUNTED_DECODES.with(Cell::get), 1);
    drop(retained);
    Ok(true)
}

#[wasm_bindgen]
pub async fn optional_worker_check(url: String, crash: bool) -> Result<bool, JsValue> {
    let (parent, _) = aktor::aktor_start(aktor::AktorSetup {
        actors: (),
        grace: Duration::from_secs(1),
        on_close: |_| {},
    })
    .await
    .map_err(|(_, report)| JsValue::from_str(&report))?;
    let (app, _) = aktor::aktor_run(
        &parent,
        aktor::AktorRunnerSetup {
            actors: runner_worker("archive", &url, options()),
            grace: Duration::from_secs(1),
            on_close: |_| {},
        },
    )
    .await
    .map_err(|(_, report)| JsValue::from_str(&report))?;
    let owner = app;
    if crash {
        assert!(matches!(
            operation(&owner, 1).await,
            Err(aktor::AktorRunnerEnded)
        ));
    } else {
        assert_eq!(operation(&owner, 0).await.unwrap(), Err(InvalidMode(0)));
    }

    owner.close_now();
    let report = owner.wait_until_closed().await;
    assert_eq!(
        report.failed(),
        crash || url.contains("fail_cleanup=true"),
        "{report}"
    );
    parent.close_now();
    parent.wait_until_closed().await.into_result().unwrap();
    Ok(true)
}

#[derive(AktorData)]
struct TrapOnDrop;
struct TrapWorker;
impl AktorWorkerContract for TrapWorker {
    type State = u32;
    type Role = ();
    type Config = ();
    type Ready = ();
    type StartError = TrapOnDrop;
    type EndError = TrapOnDrop;
}

impl Drop for TrapOnDrop {
    fn drop(&mut self) {
        panic!("cleanup error destructor");
    }
}

struct RetainedGuard;
impl Drop for RetainedGuard {
    fn drop(&mut self) {
        note_retained_drop();
    }
}

const ROLLBACK_REPORT: &str = "Setup rollback finished\n`- storage rollback diagnostic";

struct BrokenReadyWorker;
impl AktorWorkerContract for BrokenReadyWorker {
    type State = u32;
    type Role = ();
    type Config = ();
    type Ready = BrokenData;
    type StartError = core::convert::Infallible;
    type EndError = core::convert::Infallible;
}

struct UnconfirmedWorker;
impl AktorWorkerContract for UnconfirmedWorker {
    type State = u32;
    type Role = ();
    type Config = ();
    type Ready = ();
    type StartError = u32;
    type EndError = String;
}

#[wasm_bindgen]
pub async fn start_unconfirmed_worker(mode: u8) -> Result<(), JsValue> {
    if mode == 7 {
        worker::serve_setup::<TrapWorker>(options(), |()| AktorServe {
            start: aktor::AktorStart::Ready(async || 0u32),
            end: async |_| Err((TrapOnDrop, String::from("database flush failed"))),
            hooks: AktorHooks::NONE,
        })
        .await?;

        return Ok(());
    }
    if mode == 6 {
        worker::serve_setup::<BrokenReadyWorker>(options(), |()| AktorServe {
            start: aktor::AktorStart::Ready(async || AktorReady {
                state: 0u32,
                ready: BrokenData,
            }),
            end: async |_: u32| {
                wasm_bindgen_futures::JsFuture::from(gate()).await.unwrap();
            },
            hooks: AktorHooks::NONE,
        })
        .await?;

        return Ok(());
    }

    worker::serve_setup::<UnconfirmedWorker>(options(), move |()| AktorServe {
        start: aktor::AktorStart::Try(async move || {
            if matches!(mode, 0 | 1 | 5) {
                let guard = RetainedGuard;
                return Err(worker::ServeFailure::Pending {
                    error: u32::from(mode),
                    report: String::from(if mode == 5 {
                        "rollback pending"
                    } else {
                        "setup still owns work"
                    }),
                    finish: Box::pin(async move {
                        let _guard = guard;
                        if mode != 5 {
                            core::future::pending::<()>().await;
                        }
                        wasm_bindgen_futures::JsFuture::from(gate()).await.unwrap();
                        break_worker_posts(2);
                        Err((String::from("storage close"), ROLLBACK_REPORT.to_owned()))
                    }),
                });
            }
            Ok(0_u32)
        }),
        end: async move |_: u32| {
            if mode == 8 {
                return Err(worker::ServeFailure::Pending {
                    error: String::from("flush failed"),
                    report: String::from("flush failed"),
                    finish: Box::pin(async {
                        break_worker_posts(2);
                        Err((String::from("storage close"), ROLLBACK_REPORT.to_owned()))
                    }),
                });
            }
            if mode == 4 || mode < 3 {
                if mode == 4 {
                    break_worker_posts(1);
                }
                let guard = RetainedGuard;
                return Err(worker::ServeFailure::Pending {
                    error: format!("cleanup {mode}"),
                    report: String::from("cleanup still owns work"),
                    finish: Box::pin(async move {
                        let _guard = guard;
                        if mode < 3 {
                            core::future::pending::<()>().await;
                        }
                        wasm_bindgen_futures::JsFuture::from(cleanup_gate())
                            .await
                            .unwrap();
                        Ok(())
                    }),
                });
            }
            wasm_bindgen_futures::JsFuture::from(cleanup_gate())
                .await
                .unwrap();
            Ok(())
        },
        hooks: AktorHooks::NONE,
    })
    .await?;

    Ok(())
}

#[wasm_bindgen]
pub async fn release_notifications_check(url: String) {
    let worker = group_setup::<UnconfirmedWorker>("writer", &format!("{url}?unconfirmed=8"));
    let (app, _) = aktor::aktor_start(aktor::AktorSetup {
        actors: worker,
        grace: Duration::from_secs(2),
        on_close: |_| {},
    })
    .await
    .unwrap();
    app.close_now();
    let report = app.wait_until_closed().await;
    let text = report.to_string();
    assert_eq!(
        text.matches("storage rollback diagnostic").count(),
        1,
        "{text}"
    );
    assert!(
        text.contains("cleanup notification failed at post 1")
            && text.contains("cleanup notification failed at post 2"),
        "{text}"
    );
}

async fn leave_unready(url: &str) {
    use aktor::AktorStuck;

    let program = format!(
        "{}?startup_gate",
        url.replace("group-worker.js", "gate-worker.js")
    );

    let (done, report) = tokio::sync::oneshot::channel();
    let mut writer = crate::worker_setup::<GatedWorker>("writer", &program, 7, options());
    writer.kind.stuck = AktorStuck::Leave;

    let opening = aktor::aktor_start(aktor::AktorSetup {
        actors: writer,
        grace: Duration::from_secs(1),
        on_close: move |r| done.send(r).unwrap(),
    });
    wasm_bindgen_futures::JsFuture::from(proof_event("configured"))
        .await
        .unwrap();
    drop(opening);
    assert!(!report.await.unwrap().failed());
    assert!(init_dropped());
}

async fn leave_queued(url: &str, fail_output: bool) {
    use aktor::*;

    let spawned = aktor::aktor_start(aktor::AktorSetup {
        actors: AktorWorkerNew {
            name: "storage".into(),
            kind: AktorKind::BrowserWebWorker::<GroupWorker>(
                format!(
                    "{}?configured",
                    url.replace("group-worker.js", "gate-worker.js")
                ),
                AktorStuck::Leave,
            ),
            config: (),
            options: options(),
        },
        grace: Duration::from_secs(1),
        on_close: |_| {},
    });
    let (group, _) = spawned.await.unwrap();
    let worker = group.clone();
    let running = operation(&worker, 4).send().await;
    let rejected = if fail_output {
        Some(bad_output(&worker).send().await)
    } else {
        None
    };
    let queued = operation(&worker, 7).send().await;

    group.close_now();
    let stopping = group.wait_until_closed();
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

fn runner_worker(
    name: &str,
    program: &str,
    options: Options,
) -> aktor::AktorWorkerNew<GroupWorker> {
    aktor::AktorWorkerNew {
        name: name.into(),
        kind: aktor::AktorKind::BrowserWebWorker::<GroupWorker>(program, aktor::AktorStuck::Kill),
        config: (),
        options,
    }
}

fn group_setup<C>(name: &str, program: &str) -> aktor::AktorWorkerNew<C>
where
    C: AktorWorkerContract<Config = ()>,
{
    crate::worker_setup::<C>(name, program, (), options())
}

#[wasm_bindgen]
pub async fn optional_group_check(url: String) -> Result<bool, JsValue> {
    let (parent, _) = aktor::aktor_start(aktor::AktorSetup {
        actors: (),
        grace: Duration::from_secs(1),
        on_close: |_| {},
    })
    .await
    .map_err(|(_, report)| JsValue::from_str(&report))?;
    use aktor::*;

    let setup = group_setup::<GroupWorker>;
    let configured = format!("{url}?configured");
    for during_call in [false, true] {
        let (started, _) = aktor::aktor_run(
            &parent,
            aktor::AktorRunnerSetup {
                actors: runner_worker("archive", &configured, options()),
                grace: Duration::from_millis(100),
                on_close: |_| {},
            },
        )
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
        started.close_now();
        assert!(started.wait_until_closed().await.failed());
    }

    let [earlier, later] = ["earlier", "later"].map(|name| {
        let mut limits = options();
        limits.capacity = 1;
        let mut worker = runner_worker(name, &configured, limits);
        worker.kind.stuck = AktorStuck::Leave;
        worker
    });
    let (started, _) = aktor_run(
        &parent,
        AktorRunnerSetup {
            actors: (earlier, later),
            grace: Duration::from_millis(300),
            on_close: |_| {},
        },
    )
    .await
    .unwrap();
    let admitted = operation(&started.0, 2).send().await.unwrap();
    let later = operation(&started.1, 2).send().await.unwrap();
    let mut waiting = core::pin::pin!(async { operation(&started.0, 9).await });
    assert!(waiting.as_mut().now_or_never().is_none());

    started.close_now();
    let (admitted, waiting, _, report) =
        futures_util::join!(admitted, waiting, later, started.wait_until_closed());
    assert_eq!(admitted, Err(AktorRunnerEnded));
    assert_eq!(waiting, Err(AktorRunnerEnded));
    assert!(
        report
            .to_string()
            .contains("Shutdown did not start cleanup for earlier")
    );

    for (query, expected) in [
        ("limits", "InvalidCapacity"),
        ("interval", "ZeroInterval"),
        ("crash", "entered worker initializer"),
    ] {
        let program = format!("{configured}&mode={query}");
        let (_, report) = aktor::aktor_run(
            &parent,
            aktor::AktorRunnerSetup {
                actors: runner_worker(query, &program, options()),
                grace: Duration::from_millis(100),
                on_close: |_| {},
            },
        )
        .await
        .err()
        .unwrap();
        assert!(report.contains(expected), "{report}");

        let attempt = aktor_start(AktorSetup {
            actors: setup(query, &program),
            on_close: |_| {},
            grace: Duration::from_millis(100),
        });
        let (_, report) = attempt.await.err().unwrap();
        assert!(report.contains(expected), "{report}");
    }

    break_post();
    let (error, _) = aktor::aktor_run(
        &parent,
        aktor::AktorRunnerSetup {
            actors: runner_worker("initialize post", &configured, options()),
            grace: Duration::from_millis(100),
            on_close: |_| {},
        },
    )
    .await
    .err()
    .unwrap();
    restore_post();
    assert!(matches!(error, aktor::AktorStartError::Failed));

    let mut invalid = setup("empty byte budget", &configured);
    invalid.options.max_outstanding_bytes = 0;
    let invalid = aktor_start(AktorSetup {
        actors: invalid,
        grace: Duration::from_millis(100),
        on_close: |_| {},
    })
    .await
    .err()
    .expect("empty byte budget admitted");
    assert!(invalid.1.contains("InvalidByteBudget(0)"), "{}", invalid.1);
    let missing = aktor::aktor_start(aktor::AktorSetup {
        actors: (
            setup("preferences", &configured),
            setup("unavailable", "/missing-worker.js"),
        ),
        grace: Duration::from_millis(100),
        on_close: |_| {},
    });
    let (_, failed) = missing
        .await
        .err()
        .expect("missing tuple member passed startup");
    assert!(failed.contains("/missing-worker.js"));
    let (replacement, _) = aktor::aktor_run(
        &parent,
        aktor::AktorRunnerSetup {
            actors: runner_worker("replacement", &configured, options()),
            grace: Duration::from_millis(100),
            on_close: |_| {},
        },
    )
    .await
    .unwrap();
    replacement.close_now();
    assert!(!replacement.wait_until_closed().await.failed());
    release_notifications_check(url.clone()).await;

    let typed_program = format!("{configured}&mode=typed_error");
    let mut turso = setup("turso", &typed_program);
    turso.kind.stuck = AktorStuck::Leave;

    let attempt = aktor_start(AktorSetup {
        actors: turso,
        on_close: |_| {},
        grace: Duration::from_millis(100),
    });
    let (failure, report) = attempt.await.err().unwrap();
    assert!(
        matches!(
            &failure,
            aktor::AktorStartError::Initializer { error: data, .. } if data.code == 42 && data.option == Some(None)
        ),
        "{report}"
    );
    assert!(report.contains("wrong storage key"));

    leave_unready(&url).await;
    leave_queued(&url, false).await;
    leave_queued(&url, true).await;

    parent.close_now();
    parent.wait_until_closed().await.into_result().unwrap();
    Ok(true)
}

#[wasm_bindgen]
pub async fn incompatible_owner_check(url: String, startup: bool) -> Result<bool, JsValue> {
    let opening = aktor::aktor_start(aktor::AktorSetup {
        actors: group_setup::<WrongDataWorker>("preflight", &url),
        grace: Duration::from_secs(1),
        on_close: |_| {},
    });
    if startup {
        wasm_bindgen_futures::JsFuture::from(proof_event("configured")).await?;
        release_worker();
    }
    let (error, report) = opening.await.err().unwrap();
    Ok(matches!(error, aktor::AktorStartError::Failed) && report.contains("WorkerCause::Build"))
}

struct RejectedWorker;
impl AktorWorkerContract for RejectedWorker {
    type State = u32;
    type Role = ();
    type Config = ();
    type Ready = ();
    type StartError = ();
    type EndError = ();
}

#[wasm_bindgen]
pub async fn start_rejected_worker() -> Result<(), JsValue> {
    let rejected = worker::serve_setup::<RejectedWorker>(options(), |()| AktorServe {
        start: aktor::AktorStart::Try(async || {
            Err::<u32, _>((
                (),
                String::from("setup rollback finished\n`- storage rollback diagnostic"),
            ))
        }),
        end: (),
        hooks: AktorHooks::NONE,
    })
    .await
    .expect_err("initializer rejected");

    if rejected.matches("storage rollback diagnostic").count() != 1 {
        return Err(JsValue::from_str(&rejected));
    }
    Ok(())
}

#[wasm_bindgen]
pub async fn start_raw_unready_worker() -> Result<(), JsValue> {
    note_configured();
    wasm_bindgen_futures::JsFuture::from(gate()).await?;
    start_group_worker(false, false, false).await
}
