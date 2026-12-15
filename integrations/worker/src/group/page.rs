use super::*;
use crate::browser::page::startup;
use aktor::{AktorWorker, AktorWorkerOptions, dispatch::DataCodec};
use futures_util::FutureExt;
use serde::Serialize;
use std::{cell::RefCell, future::Future, rc::Rc};

thread_local! { static CLOSING: RefCell<Option<aktor::AktorStarted<AktorWorker<GroupWorker>, aktor::AktorGroup>>> = const { RefCell::new(None) }; }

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
    Ok(serialization_shutdown(&url).await.er_report()?)
}

#[derive(Er)]
pub struct SerializationShutdownErr {
    pub msg: &'static str,
}
async fn serialization_shutdown(url: &str) -> ErResult<bool, SerializationShutdownErr> {
    use aktor::{AktorOperation, dispatch::Transport};

    let (actors, _) = aktor::aktor_start(aktor::AktorSetup {
        actors: crate::worker_setup::<GroupWorker>("serialization shutdown", url, (), options()),
        grace: std::time::Duration::from_secs(5),
        on_close: |_| {},
    })
    .await
    .er("start serialization shutdown")?;
    let worker = actors.clone();

    assert_eq!(worker.outstanding(), (0, 0));
    CLOSING.with(|stored| *stored.borrow_mut() = Some(actors.clone()));

    let request = <&AktorWorker<GroupWorker> as Transport<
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

    let mut sending = Box::pin(request.send());
    let admitted = sending.as_mut().now_or_never();
    if let Some(reply) = admitted {
        assert_eq!(reply.await, Ok(7));
    }
    actors.wait_until_closed().await.into_result().unwrap();
    assert_eq!(worker.outstanding(), (0, 0));
    let report = actors.close_now().await;
    assert!(!report.failed());

    let (actors, _) = aktor::aktor_start(aktor::AktorSetup {
        actors: crate::worker_setup::<GroupWorker>("posting failure", url, (), options()),
        grace: std::time::Duration::from_secs(5),
        on_close: |_| {},
    })
    .await
    .er("start posting failure")?;
    let worker = actors.clone();

    break_post();
    let committed = operation(&worker, 0).send().now_or_never();
    restore_post();
    let reply = committed.expect("posting failure happens after admission");
    assert!(reply.now_or_never().is_none());
    assert!(actors.wait_until_closed().await.failed());

    let (actors, _) = aktor::aktor_start(aktor::AktorSetup {
        actors: crate::worker_setup::<GroupWorker>("explicit termination", url, (), options()),
        grace: std::time::Duration::from_secs(5),
        on_close: |_| {},
    })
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
    let (actors, _) = aktor::aktor_start(aktor::AktorSetup {
        actors: crate::worker_setup::<GroupWorker>(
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
        assert_eq!(reply.take().unwrap().await, Ok(4));
    }

    drop(reply);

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

#[wasm_bindgen]
pub async fn cancel_configured_check(url: String) -> Result<bool, JsValue> {
    Ok(cancel_configured(&url).await.er_report()?)
}

#[derive(Er)]
pub struct CancelConfiguredErr {
    pub msg: &'static str,
}
async fn cancel_configured(url: &str) -> ErResult<bool, CancelConfiguredErr> {
    let (parent, _) = aktor::aktor_start(aktor::AktorSetup {
        actors: (),
        grace: Duration::from_secs(1),
        on_close: |_| {},
    })
    .await
    .er("start parent")?;
    let (done, report) = tokio::sync::oneshot::channel();
    let starting = aktor::aktor_run(
        &parent,
        aktor::AktorRunnerSetup {
            actors: crate::worker_setup::<GatedWorker>("gated", url, 7, options()),
            grace: Duration::from_secs(1),
            on_close: move |r| done.send(r).unwrap(),
        },
    );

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

    let (group, _) = aktor::aktor_start(aktor::AktorSetup {
        actors: group_setup::<GroupWorker>("sessions", url),
        grace: std::time::Duration::from_secs(1),
        on_close: |_| {},
    })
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
        let (group, _) = aktor::aktor_start(aktor::AktorSetup {
            actors: crate::worker_setup::<RoleWorker>("other", url, (), options()),
            grace: std::time::Duration::from_secs(1),
            on_close: |_| {},
        })
        .await
        .er("start other")?;
        let actor = group.clone();

        let output = other_operation(&actor).await;

        group.close_now().await.into_result().er("close other")?;
        return serde_json::to_string(&output).er("encode output");
    }

    let opened = match aktor::aktor_start(aktor::AktorSetup {
        actors: group_setup::<ExpectedSignature>("registration", url),
        grace: std::time::Duration::from_secs(1),
        on_close: |_| {},
    })
    .await
    {
        Ok((group, opened)) => {
            assert!(!group.close_now().await.failed());
            Ok(opened)
        }
        Err(error) => Err(error),
    };
    let result = startup(opened, |error| serde_json::json!(error));
    serde_json::to_string(&result).er("encode startup")
}

#[derive(Serialize)]
struct Check {
    failed: bool,
    report: String,
    hook_count: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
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
    C: AktorWorkerContract<State = u32, Role = (), Ready = (), Config = ()>,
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
            })
            .er("encode build failure");
        }
        Err((_, report)) => {
            let error = GroupCheckErr::new("start group");
            er_bail!(error.er_save("report", report))
        }
    };
    let (storage, audio) = (group.0.clone(), group.1.clone());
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
                deferred = Some(operation(&storage, 1).send().await);
                core::future::pending::<()>().await;
            }
            2 | 3 => {
                let reply = operation(&storage, mode).send().await;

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
                let _reply = bad_output(&storage).send().await;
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

    serde_json::to_string(&Check {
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
    let (actors, _) = aktor::aktor_start(aktor::AktorSetup {
        actors: (
            crate::worker_setup::<GroupWorker>(
                "storage",
                url,
                (),
                AktorWorkerOptions {
                    max_outstanding_calls: 1,
                    ..options()
                },
            ),
            crate::worker_setup::<RoleWorker>("audio", &format!("{url}?other"), (), options()),
            aktor::AktorNew {
                name: "audio reader".into(),
                kind: aktor::AktorKind::BrowserLocal,
                start: aktor::AktorStart::Ready(async |audio: AktorWorker<RoleWorker>| {
                    assert_eq!(other_operation(&audio).await, 17);
                }),
                end: (),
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
    let closing = actors.close_now();

    assert!(sending.as_mut().now_or_never().is_none());

    drop(sending);
    drop(occupied);

    let report = closing.await;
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

    let (actors, _) = aktor::aktor_start(aktor::AktorSetup {
        actors: crate::worker_setup::<RoleWorker>("audio", &format!("{url}?other"), (), options()),
        grace: Duration::from_millis(500),
        on_close: async move |_| {
            notified.send(()).unwrap();
        },
    })
    .await
    .er(())?;
    let audio = actors.clone();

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
        let (app, _) = aktor::aktor_start(aktor::AktorSetup {
            actors: primary,
            grace: Duration::from_secs(1),
            on_close: |_| {},
        })
        .await
        .er(same_worker)?;
        failed_call(&app, &app, &app).await;
        return Ok(true);
    }

    let (app, _) = aktor::aktor_start(aktor::AktorSetup {
        actors: (primary, managed_worker("secondary", url, prepared)),
        grace: Duration::from_secs(1),
        on_close: |_| {},
    })
    .await
    .er(same_worker)?;
    failed_call(&app, &app.0, &app.1).await;
    Ok(true)
}

async fn failed_call<H>(
    group: &aktor::AktorStarted<H, aktor::AktorGroup>,
    primary: &AktorWorker<GroupWorker>,
    draining: &AktorWorker<GroupWorker>,
) {
    let mut reply = operation(draining, 10).send().await;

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
    let completed = group.wait_until_closed();
    let mut counted = aktor::dispatch::Transport::<u32, (u32,), CountedOutput>::request(
        &*group,
        aktor::AktorOperation {
            name: operation::NAME,
            caller: core::panic::Location::caller(),
        },
        (0_u32,),
    )
    .send()
    .await;
    let mut reply = bad_output(&*group).send().await;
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
    let (parent, _) = aktor::aktor_start(aktor::AktorSetup {
        actors: (),
        grace: Duration::from_secs(1),
        on_close: |_| {},
    })
    .await
    .er("start parent")?;
    let (app, _) = aktor::aktor_run(
        &parent,
        aktor::AktorRunnerSetup {
            actors: runner_worker("archive", url, options()),
            grace: Duration::from_secs(1),
            on_close: |_| {},
        },
    )
    .await
    .er("run archive")?;
    let owner = app;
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
    parent.close_now().await.into_result().unwrap();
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

    let opening = aktor::aktor_start(aktor::AktorSetup {
        actors: writer,
        grace: Duration::from_secs(1),
        on_close: move |r| done.send(r).unwrap(),
    });
    wasm_bindgen_futures::JsFuture::from(worker_event("configured"))
        .await
        .unwrap();
    drop(opening);
    assert!(!report.await.unwrap().failed());
    assert!(init_dropped());
}

async fn leave_queued(url: &str, fail_output: bool) {
    use aktor::*;

    let spawned = aktor::aktor_start(aktor::AktorSetup {
        actors: AktorWorkerNew::<GroupWorker> {
            name: "storage".into(),
            program: format!(
                "{}?configured",
                url.replace("group-worker.js", "gate-worker.js")
            ),
            stuck: AktorStuck::Leave,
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

fn runner_worker(
    name: &str,
    program: &str,
    options: AktorWorkerOptions,
) -> aktor::AktorWorkerNew<GroupWorker> {
    aktor::AktorWorkerNew {
        name: name.into(),
        program: program.into(),
        stuck: aktor::AktorStuck::Kill,
        config: (),
        options,
    }
}

#[wasm_bindgen]
pub async fn optional_group_check(url: String) -> Result<bool, JsValue> {
    Ok(optional_group(&url).await.er_report()?)
}

#[derive(Er)]
pub struct OptionalGroupErr;
async fn optional_group(url: &str) -> ErResult<bool, OptionalGroupErr> {
    let (parent, _) = aktor::aktor_start(aktor::AktorSetup {
        actors: (),
        grace: Duration::from_secs(1),
        on_close: |_| {},
    })
    .await
    .er(())?;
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
        assert!(started.close_now().await.failed());
    }

    let [earlier, later] = ["earlier", "later"].map(|name| {
        let mut limits = options();
        limits.max_outstanding_calls = 1;
        let mut worker = runner_worker(name, &configured, limits);
        worker.stuck = AktorStuck::Leave;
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
    let admitted = operation(&started.0, 2).send().await;
    let later = operation(&started.1, 2).send().await;
    let mut waiting = core::pin::pin!(async { operation(&started.0, 9).await });
    assert!(waiting.as_mut().now_or_never().is_none());

    let (admitted, waiting, _, report) =
        futures_util::join!(admitted, waiting, later, started.close_now());
    assert_eq!(admitted, Err(AktorRunnerEnded));
    assert_eq!(waiting, Err(AktorRunnerEnded));
    assert!(
        report
            .to_string()
            .contains("Shutdown did not start cleanup for earlier")
    );

    for (query, expected) in [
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
    assert!(!replacement.close_now().await.failed());

    let typed_program = format!("{configured}&mode=typed_error");
    let mut turso = setup("turso", &typed_program);
    turso.stuck = AktorStuck::Leave;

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

    leave_unready(url).await;
    leave_queued(url, false).await;
    leave_queued(url, true).await;

    parent.close_now().await.into_result().unwrap();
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
    let opening = aktor::aktor_start(aktor::AktorSetup {
        actors: group_setup::<WrongDataWorker>("preflight", url),
        grace: Duration::from_secs(1),
        on_close: move |report| closed.send(report).unwrap(),
    });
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
