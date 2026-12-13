use aktor::*;
use core::{
    future::{Ready, ready},
    sync::atomic::{AtomicBool, AtomicUsize, Ordering},
};
use er::*;
use std::{cell::Cell, rc::Rc, sync::Arc};
use wasm_bindgen::prelude::*;

#[wasm_bindgen(inline_js = "export function clock() { return performance.now(); }")]
extern "C" {
    fn clock() -> f64;
}

#[wasm_bindgen(inline_js = r#"
let previousWorker;
let trackedWorker;

export function trackThread() {
    previousWorker = globalThis.Worker;
    globalThis.Worker = class extends previousWorker {
        constructor(...args) {
            super(...args);
            trackedWorker = this;
        }
    };
}

export function restoreWorker() {
    globalThis.Worker = previousWorker;
}

export function failThread(message) {
    trackedWorker.dispatchEvent(new ErrorEvent('error', { message }));
}

export function delayedProbe(memory, address) {
    const view = new Uint32Array(memory.buffer, address, 2);
    const PreviousError = Error;
    globalThis.Error = class extends PreviousError {
        constructor(message, options) {
            super(message, options);
            if (message === 'actor worker already stopped') Atomics.add(view, 1, 1);
        }
    };
    let pending = Promise.resolve();

    for (let i = 0; i < 128; i++) pending = pending.then(() => {});

    return pending.then(() => {
        Atomics.store(view, 0, 1);
    });
}
"#)]
extern "C" {
    #[wasm_bindgen(js_name = delayedProbe)]
    fn delayed_probe(memory: JsValue, address: u32) -> js_sys::Promise;
    #[wasm_bindgen(js_name = trackThread)]
    fn track_thread();
    #[wasm_bindgen(js_name = restoreWorker)]
    fn restore_worker();
    #[wasm_bindgen(js_name = failThread)]
    fn fail_thread(message: &str);
}

static CLEANED: AtomicUsize = AtomicUsize::new(0);

struct State(Rc<Cell<u32>>);

struct Payload {
    bytes: Vec<u8>,
    drops: Arc<AtomicUsize>,
}
impl Drop for Payload {
    fn drop(&mut self) {
        self.drops.fetch_add(1, Ordering::SeqCst);
    }
}

#[aktor]
async fn echo(_: &State, input: Payload) -> Payload {
    input
}

#[aktor]
async fn instance(_: &State) -> bool {
    wasm_bindgen::instance()
        .dyn_into::<js_sys::WebAssembly::Instance>()
        .is_ok()
}

#[aktor]
async fn forward(_: &State, other: AktorCrossCore<State>, input: Payload) -> Payload {
    echo(&other, input).await.unwrap()
}

#[aktor(latest)]
async fn set(state: &mut State, value: u32) -> u32 {
    state.0.replace(value)
}

#[aktor]
async fn hold(_: &State, entered: Arc<AtomicBool>, release: Arc<AtomicBool>) {
    entered.store(true, Ordering::Release);

    while !release.load(Ordering::Acquire) {
        gloo_timers::future::TimeoutFuture::new(1).await;
    }
}

#[aktor]
async fn park(_: &State, entered: Arc<AtomicBool>) {
    entered.store(true, Ordering::Release);
    core::future::pending().await
}

#[aktor]
async fn block(_: &State, entered: Arc<AtomicBool>, release: Arc<AtomicBool>) {
    entered.store(true, Ordering::Release);

    while !release.load(Ordering::Acquire) {
        core::hint::spin_loop();
    }
}

#[aktor]
async fn stop(_: &State, requested: tokio::sync::oneshot::Sender<()>) {
    requested.send(()).unwrap();
}

#[aktor]
async fn observe(_: &State, closing: AktorClosed) -> bool {
    closing.await.failed()
}

#[aktor]
async fn parallel(_: &State, entered: Arc<AtomicUsize>) -> Result<(), String> {
    entered.fetch_add(1, Ordering::SeqCst);
    let deadline = js_sys::Date::now() + 1500.0;

    while entered.load(Ordering::SeqCst) != 2 {
        if js_sys::Date::now() > deadline {
            return Err("owners could not run concurrently".into());
        }

        core::hint::spin_loop();
    }

    Ok(())
}

fn open() -> Ready<Result<State, (std::io::Error, String)>> {
    ready(Ok(State(Rc::new(Cell::new(0)))))
}

fn close(state: State) -> Result<(), (std::io::Error, String)> {
    CLEANED.fetch_add(1, Ordering::SeqCst);
    drop(state);
    Ok(())
}

fn setup(
    program: &str,
    name: &str,
    start: fn() -> Ready<Result<State, (std::io::Error, String)>>,
    end: fn(State) -> Result<(), (std::io::Error, String)>,
) -> impl AktorDefinition<AktorCrossCore<State>, std::io::Error> {
    AktorNew {
        name: name.into(),
        kind: AktorKind::BrowserThread {
            stuck: AktorStuck::Kill,
            program: program.into(),
        },
        start: AktorStart::Try(start),
        end,
    }
    .capacity(1)
}

#[wasm_bindgen]
pub async fn check(program: String) -> Result<String, JsValue> {
    Ok(shared_check(&program).await.er_report()?)
}

#[derive(Er)]
pub struct CheckErr {
    pub msg: &'static str,
}
async fn shared_check(program: &str) -> ErResult<String, CheckErr> {
    let before = CLEANED.load(Ordering::SeqCst);
    let actors = aktor_start(AktorSetup {
        actors: (
            setup(program, "first", open, close),
            setup(program, "second", open, close),
        ),
        on_close: |_| {},
        grace: std::time::Duration::from_secs(5),
    });
    let (actors, _) = actors.await.er("start shared owners")?;
    let (first, second) = (&actors.0, &actors.1);
    if !instance(first).await.unwrap() {
        er_bail!("worker lost its WebAssembly.Instance");
    }

    let drops = Arc::new(AtomicUsize::new(0));
    let value = Payload {
        bytes: vec![19; 2 * 1024 * 1024],
        drops: drops.clone(),
    };
    let pointer = value.bytes.as_ptr();
    let value = forward(first, second.clone(), value).await.unwrap();
    let value = echo(first, value).await.unwrap();

    if value.bytes.as_ptr() != pointer || value.bytes.iter().any(|byte| *byte != 19) {
        er_bail!("owned payload was copied or corrupted");
    }

    drop(value);

    if drops.load(Ordering::SeqCst) != 1 {
        er_bail!("owned payload was not dropped exactly once");
    }

    let entered = Arc::new(AtomicUsize::new(0));
    let (left, right) = futures_util::future::join(
        parallel(first, entered.clone()).into_future(),
        parallel(second, entered).into_future(),
    )
    .await;
    er_all!(
        CheckErr::new("parallel owners"),
        [left.unwrap(), right.unwrap()]
    )?;

    let entered = Arc::new(AtomicBool::new(false));
    let release = Arc::new(AtomicBool::new(false));
    let mut running = hold(first, entered.clone(), release.clone())
        .send()
        .await
        .unwrap();

    while !entered.load(Ordering::Acquire) {
        gloo_timers::future::TimeoutFuture::new(1).await;
    }

    let admitted = running.timeout(std::time::Duration::from_millis(1)).await;
    let queued = instance(first).send().await.unwrap();
    let pending = set(first, 88)
        .timeout(std::time::Duration::from_millis(1))
        .await;

    if admitted.is_ok() || pending.is_ok() {
        er_bail!("a blocked shared call finished before its deadline");
    }

    let (sender, _) = set(first, 1).latest();

    for value in 2..=1000 {
        sender.send(value);
    }

    drop(sender);

    // An ordinary read could overtake the update. Stay in the same queue.
    let (probe, mut results) = set(first, 0).latest();
    drop(probe);

    let closing = actors.close_now();
    release.store(true, Ordering::Release);

    let (running, queued) = (running.await, queued.await);
    if running.is_err() || queued.is_err() {
        let report = actors.wait_until_closed().await.to_string();
        er_all!(
            "calls failed during close",
            [
                running.er(|| CheckErr::new("running call")),
                queued.er(|| CheckErr::new("queued write")),
            ]
        )
        .er_save("report", report)?;
    }

    if results.next().await != Some(Ok(1000)) || results.next().await.is_some() {
        er_bail!("shared latest lost its final replacement during shutdown");
    }

    let report = closing.await;

    if report.failed() || CLEANED.load(Ordering::SeqCst) != before + 2 {
        er_bail!(CheckErr::new("shared cleanup").er_save("report", report.to_string()));
    }

    Ok("2 MiB owned round trip, same allocation, worker-to-worker calls, parallel owners, latest and cleanup passed".into())
}

fn refused() -> Ready<Result<State, (std::io::Error, String)>> {
    ready(Err((
        std::io::Error::other("shared startup refused"),
        "shared startup refused".into(),
    )))
}

fn bad_cleanup(state: State) -> Result<(), (std::io::Error, String)> {
    drop(state);
    Err((
        std::io::Error::other("shared cleanup refused"),
        "shared cleanup refused".into(),
    ))
}

#[aktor]
async fn crash(_: &State) {
    panic!("shared operation panicked");
}

#[wasm_bindgen]
pub async fn failures(program: String) -> Result<(), JsValue> {
    Ok(shared_failures(&program).await.er_report()?)
}

#[derive(Er)]
pub struct FailuresErr {
    pub msg: &'static str,
}
async fn shared_failures(program: &str) -> ErResult<(), FailuresErr> {
    let (notify, callback) = tokio::sync::oneshot::channel();
    let refused = setup(program, "refused", refused, close);
    let attempt = aktor_start(AktorSetup {
        actors: refused,
        on_close: move |_| notify.send(()).unwrap(),
        grace: std::time::Duration::from_secs(5),
    });
    let startup = attempt.await;

    assert!(callback.await.is_err());
    match startup {
        Err((error, report))
            if matches!(&error, aktor::AktorStartError::Initializer { error: e, .. } if e.to_string() == "shared startup refused")
                && report.matches("shared startup refused").count() == 1 => {}
        _ => {
            er_bail!("shared startup did not report completed rollback");
        }
    }

    let (notify, callback) = tokio::sync::oneshot::channel();
    let bad_program = "data:text/javascript,throw new Error('shared worker import refused')";
    let attempt = aktor_start(AktorSetup {
        actors: setup(bad_program, "bootstrap error", open, close),
        on_close: move |_| notify.send(()).unwrap(),
        grace: std::time::Duration::from_secs(5),
    });
    let startup = attempt.await;

    assert!(callback.await.is_err());
    match startup {
        Err((error, report))
            if matches!(error, aktor::AktorStartError::Failed)
                && report.contains("shared worker import refused") => {}
        _ => {
            er_bail!("shared worker lost its bootstrap error");
        }
    }

    let injected = "early worker error";
    for mode in 0..5 {
        let cleaned = CLEANED.load(Ordering::SeqCst);
        let end = if mode == 0 { bad_cleanup } else { close };
        let owner = setup(program, "failure", open, end);
        let phase = match mode {
            3 => Some("AktorPhase::Call"),
            4 => Some("AktorPhase::Runner"),
            _ => None,
        };

        if phase.is_some() {
            track_thread();
        }

        let actors = aktor_start(AktorSetup {
            actors: owner,
            on_close: |_| {},
            grace: std::time::Duration::from_millis(300),
        });
        let ready = actors.await;

        if phase.is_some() {
            restore_worker();
        }

        let (actors, _) = ready.er("start failure owner")?;
        let mut abandoned = None;
        let release = Arc::new(AtomicBool::new(false));

        if mode == 1 {
            crash(&actors).cast().await.unwrap();
        } else if mode == 2 {
            let entered = Arc::new(AtomicBool::new(false));
            abandoned = Some(park(&actors, entered.clone()).send().await.unwrap());

            while !entered.load(Ordering::Acquire) {
                gloo_timers::future::TimeoutFuture::new(1).await;
            }
        } else if mode == 3 {
            let entered = Arc::new(AtomicBool::new(false));
            abandoned = Some(
                hold(&actors, entered.clone(), release.clone())
                    .send()
                    .await
                    .unwrap(),
            );

            while !entered.load(Ordering::Acquire) {
                gloo_timers::future::TimeoutFuture::new(1).await;
            }
        }

        if phase.is_some() {
            fail_thread(injected);
        }
        let stopping = if mode == 1 || phase.is_some() {
            actors.wait_until_closed()
        } else {
            actors.close_now()
        };
        release.store(true, Ordering::Release);
        let report = stopping.await;

        if let Some(phase) = phase {
            let text = report.to_string();
            let interrupted = text
                .lines()
                .zip(text.lines().skip(1))
                .any(|(source, cause)| {
                    source.contains(phase)
                        && (mode != 3 || source.contains(hold::NAME))
                        && cause.contains(injected)
                });

            if !interrupted {
                er_bail!(FailuresErr::new("worker error or phase missing").er_save("report", text));
            }

            match actors.completion().await {
                Err((_, report)) if report.contains(injected) => {}
                other => er_bail!("worker completion lost the injected error", other),
            }
        }

        if mode == 0 && report.to_string().matches("shared cleanup refused").count() != 1 {
            er_bail!(
                FailuresErr::new("shared cleanup returned").er_save("report", report.to_string())
            );
        }
        if !report.failed() || (mode == 2 && CLEANED.load(Ordering::SeqCst) != cleaned) {
            er_bail!(
                FailuresErr::new("shared failure mode")
                    .er_save("mode", mode.to_string())
                    .er_save("report", report.to_string())
            );
        }

        drop(abandoned);
    }

    stuck_calls(program).await.er("stuck calls")?;
    Ok(())
}

#[derive(Er)]
pub struct StuckCallsErr {
    pub msg: &'static str,
}
async fn stuck_calls(program: &str) -> ErResult<(), StuckCallsErr> {
    for stuck in [AktorStuck::Kill, AktorStuck::Leave] {
        let grace_ms: u32 = match stuck {
            AktorStuck::Kill => 300,
            AktorStuck::Leave => 1000,
        };
        let actors = aktor_start(AktorSetup {
            actors: AktorNew {
                name: "stuck call".into(),
                kind: AktorKind::BrowserThread {
                    stuck,
                    program: program.into(),
                },
                start: AktorStart::Try(open),
                end: (),
            },
            on_close: |_| {},
            grace: std::time::Duration::from_millis(grace_ms.into()),
        });
        let (actors, _) = actors.await.er("start stuck owner")?;
        let entered = Arc::new(AtomicBool::new(false));
        let release = Arc::new(AtomicBool::new(false));
        let reply = match stuck {
            AktorStuck::Kill => block(&actors, entered.clone(), release.clone())
                .send()
                .await
                .unwrap(),
            AktorStuck::Leave => hold(&actors, entered.clone(), release.clone())
                .send()
                .await
                .unwrap(),
        };

        while !entered.load(Ordering::Acquire) {
            gloo_timers::future::TimeoutFuture::new(1).await;
        }

        let stopping = actors.close_now();
        match stuck {
            AktorStuck::Kill => {
                let report = stopping.await;
                release.store(true, Ordering::Release);

                if !report.failed() || !report.to_string().contains("stuck call") {
                    er_bail!(
                        StuckCallsErr::new("blocked thread missing")
                            .er_save("report", report.to_string())
                    );
                }
            }
            AktorStuck::Leave => {
                gloo_timers::future::TimeoutFuture::new(grace_ms + 10).await;
                release.store(true, Ordering::Release);

                let report = stopping.await;
                report.into_result().er("late call cleanup")?;
                reply.await.unwrap();
            }
        }
    }

    Ok(())
}

#[cfg(feature = "non-send")]
#[aktor]
async fn invalid(_: &State, input: Rc<u32>) -> Rc<u32> {
    input
}

#[cfg(feature = "non-send")]
async fn cannot_transfer(handle: &AktorCrossCore<State>) {
    invalid(handle, Rc::new(1)).await;
}

#[wasm_bindgen]
pub async fn bootstrap(program: String) -> Result<(), JsValue> {
    Ok(dropped_startup(&program).await.er_report()?)
}

#[wasm_bindgen]
pub async fn controls(program: String) -> Result<(), JsValue> {
    Ok(shared_controls(&program).await.er_report()?)
}

#[derive(Er)]
pub struct ControlsErr {
    pub msg: &'static str,
}
async fn shared_controls(program: &str) -> ErResult<(), ControlsErr> {
    let observer = aktor_start(AktorSetup {
        actors: setup(program, "observer", open, close),
        on_close: |_| {},
        grace: std::time::Duration::from_secs(5),
    });
    let (observer, _) = observer.await.er("start observer")?;

    for (fail, overdue) in [(false, false), (true, false), (false, true)] {
        let cleaned = Arc::new(AtomicBool::new(false));
        let finished = cleaned.clone();
        let actors = aktor_start(AktorSetup {
            actors: AktorNew {
                name: "control".into(),
                kind: AktorKind::BrowserThread {
                    stuck: AktorStuck::Kill,
                    program: program.into(),
                },
                start: AktorStart::Try(open),
                end: async move |state| {
                    if overdue {
                        core::future::pending::<()>().await;
                    }

                    drop(state);
                    finished.store(true, Ordering::Release);
                    if fail {
                        Err((
                            std::io::Error::other("worker requested failure"),
                            String::from("worker requested failure"),
                        ))
                    } else {
                        Ok(())
                    }
                },
            },
            on_close: |_| {},
            grace: if overdue {
                std::time::Duration::from_millis(300)
            } else {
                std::time::Duration::from_secs(5)
            },
        });
        let (actors, _) = actors.await.er("start control")?;
        let observed = observe(&*observer, actors.wait_until_closed())
            .send()
            .await
            .unwrap();
        let (request, received) = tokio::sync::oneshot::channel();
        stop(&actors, request).await.unwrap();
        received.await.unwrap();
        let report = actors.close_now().await;
        let observed = observed.await.unwrap();

        if observed != report.failed()
            || observed != (fail || overdue)
            || cleaned.load(Ordering::Acquire) == overdue
        {
            er_bail!(
                ControlsErr::new("cross-worker controls").er_save("report", report.to_string())
            );
        }
    }

    let report = observer.close_now().await;
    if report.failed() {
        er_bail!(ControlsErr::new("observer cleanup").er_save("report", report.to_string()));
    }

    Ok(())
}

#[derive(Er)]
pub struct DroppedStartupErr {
    pub msg: &'static str,
}
async fn dropped_startup(program: &str) -> ErResult<(), DroppedStartupErr> {
    let (done, report) = tokio::sync::oneshot::channel();
    let started = aktor_start(AktorSetup {
        actors: setup(program, "cancelled bootstrap", open, close),
        on_close: move |report| done.send(report).unwrap(),
        grace: std::time::Duration::from_millis(300),
    });
    gloo_timers::future::TimeoutFuture::new(10).await;
    drop(started);

    let report = report.await.er("cancelled bootstrap never closed")?;
    if report.failed() {
        er_bail!(
            DroppedStartupErr::new("cancelled bootstrap").er_save("report", report.to_string())
        );
    }

    for pending in [false, true] {
        let before = CLEANED.load(Ordering::SeqCst);
        let entered = Arc::new(AtomicBool::new(false));
        let starting = entered.clone();
        let (release, wait) = tokio::sync::oneshot::channel::<()>();
        let (closed, report) = tokio::sync::oneshot::channel();
        let started = aktor_start(AktorSetup {
            actors: AktorNew {
                name: "dropped startup".into(),
                kind: AktorKind::BrowserThread {
                    stuck: AktorStuck::Leave,
                    program: program.into(),
                },
                start: AktorStart::Try(async move || {
                    starting.store(true, Ordering::Release);
                    if pending {
                        wait.await.unwrap();
                    }
                    open().await
                }),
                end: close,
            },
            on_close: move |report| closed.send(report).unwrap(),
            grace: std::time::Duration::from_secs(5),
        });

        let deadline = clock() + 5000.0;
        while !entered.load(Ordering::Acquire) && clock() < deadline {
            gloo_timers::future::TimeoutFuture::new(1).await;
        }

        drop(started);

        if !entered.load(Ordering::Acquire) {
            er_bail!("shared initializer did not enter");
        }

        assert!(!report.await.unwrap().failed());
        assert!(release.is_closed());
        assert_eq!(
            CLEANED.load(Ordering::SeqCst),
            before + usize::from(!pending)
        );
    }

    Ok(())
}

#[wasm_bindgen]
pub async fn teardown_probe(program: String) -> Result<(), JsValue> {
    Ok(teardown(&program).await.er_report()?)
}

#[derive(Er)]
pub struct TeardownErr {
    pub msg: &'static str,
}
async fn teardown(program: &str) -> ErResult<(), TeardownErr> {
    use core::sync::atomic::AtomicU32;

    let markers = Arc::new([AtomicU32::new(0), AtomicU32::new(0)]);
    let retained = markers.clone();
    let actors = aktor_start(AktorSetup {
        actors: AktorNew {
            name: "teardown probe".into(),
            kind: AktorKind::BrowserThread {
                stuck: AktorStuck::Kill,
                program: program.into(),
            },
            start: AktorStart::Try(open),
            end: move |state| {
                drop(state);
                let retained = retained.clone();
                let address = retained.as_ptr() as u32;
                let pending = delayed_probe(wasm_bindgen::memory(), address);
                wasm_bindgen_futures::spawn_local(async move {
                    wasm_bindgen_futures::JsFuture::from(pending)
                        .await
                        .unwrap_throw();
                    drop(retained);
                });
            },
        },
        on_close: |_| {},
        grace: std::time::Duration::from_secs(5),
    });
    let (actors, _) = actors.await.er("start teardown probe")?;
    let report = actors.close_now().await;
    let deadline = clock() + 1000.0;

    while (markers[0].load(Ordering::Acquire) == 0 || markers[1].load(Ordering::Acquire) == 0)
        && clock() < deadline
    {
        gloo_timers::future::TimeoutFuture::new(1).await;
    }

    if report.failed()
        || markers[0].load(Ordering::SeqCst) != 1
        || markers[1].load(Ordering::SeqCst) == 0
    {
        er_bail!("worker teardown did not block its detached callback");
    }

    Ok(())
}
