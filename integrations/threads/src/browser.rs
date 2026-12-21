use aktor::{cross_core::AktorDeliveryError, *};
use core::{
    future::{Ready, ready},
    pin::{Pin, pin},
    sync::atomic::{AtomicBool, AtomicUsize, Ordering},
    time::Duration,
};
use er::*;
use futures_util::FutureExt;
use std::{cell::Cell, rc::Rc, sync::Arc};
use tokio::sync::oneshot;
use wasm_bindgen::prelude::*;

#[wasm_bindgen]
extern "C" {
    #[wasm_bindgen(thread_local_v2, js_name = "import.meta.url")]
    static BINDINGS_URL: js_sys::JsString;
}

#[wasm_bindgen(inline_js = "export function clock() { return performance.now(); }")]
extern "C" {
    pub fn clock() -> f64;
}

#[wasm_bindgen(inline_js = r#"
let previousWorker;
let trackedWorker;

export function bootWhileBlocked() {
    // WebKitGTK has no SharedArrayBuffer global, but its shared memory works.
    const { buffer } = new WebAssembly.Memory({ initial: 1, maximum: 1, shared: true });
    const flag = new Int32Array(buffer, 0, 1);
    const code = `
        self.onmessage = ({ data }) => {
            Atomics.store(data, 0, 1);
            Atomics.notify(data, 0);
            self.close();
        };
    `;
    const url = URL.createObjectURL(new Blob([code], { type: 'text/javascript' }));

    try {
        const worker = new Worker(url, { type: 'module' });
        worker.postMessage(flag);
        return Atomics.wait(flag, 0, 0, 5000) !== 'timed-out';
    } finally {
        URL.revokeObjectURL(url);
    }
}

export function setProgram(program) {
    globalThis.aktorProgram = program;
}

export function restoreProgram() {
    delete globalThis.aktorProgram;
}

export function markWait(memory, address) {
    const wait = Atomics.wait;
    Atomics.wait = (...args) => {
        Atomics.wait = wait;
        Atomics.store(new Uint32Array(memory.buffer, address, 1), 0, 1);
        return wait(...args);
    };
}

export function echoPort() {
    const { port1, port2 } = new MessageChannel();
    port1.onmessage = ({ data }) => port1.postMessage(data);

    return port2;
}

export function roundTrip(port) {
    return new Promise(resolve => {
        port.onmessage = ({ data }) => {
            port.close();
            resolve(data);
        };

        port.postMessage(85);
    });
}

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
            if (message === 'browser thread already stopped') Atomics.add(view, 1, 1);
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
    #[wasm_bindgen(js_name = bootWhileBlocked)]
    fn boot_while_blocked() -> bool;
    #[wasm_bindgen(js_name = setProgram)]
    fn set_program(program: &str);
    #[wasm_bindgen(js_name = restoreProgram)]
    fn restore_program();
    #[wasm_bindgen(js_name = markWait)]
    fn mark_wait(memory: JsValue, address: u32);
    #[wasm_bindgen(js_name = echoPort)]
    fn echo_port() -> web_sys::MessagePort;
    #[wasm_bindgen(js_name = roundTrip)]
    fn round_trip(port: &web_sys::MessagePort) -> js_sys::Promise;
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
async fn forward(
    _: &State,
    other: AktorCrossCore<State>,
    input: Payload,
) -> Result<Payload, (AktorDeliveryError, String)> {
    echo(&other, input).await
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
async fn stop(_: &State, requested: oneshot::Sender<()>) {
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

type Opened = Ready<Result<State, (std::io::Error, String)>>;

fn setup(
    name: &str,
    start: fn() -> Opened,
    end: fn(State) -> Result<(), (std::io::Error, String)>,
) -> impl AktorTryDefinition<AktorCrossCore<State>, std::io::Error> {
    AktorNew {
        name: name.into(),
        kind: AktorKind::BrowserThread(AktorStuck::Kill),
        start: AktorStart::Try(start),
        end,
    }
    .capacity(1)
}

// Nothing starts before the first poll.
fn begin<F: Future>(starting: F) -> Pin<Box<F>> {
    let mut starting = Box::pin(starting);
    assert!(starting.as_mut().now_or_never().is_none());
    starting
}

#[wasm_bindgen]
pub async fn check(program: String) -> Result<String, JsValue> {
    // Starting any worker first would already install the panic hook.
    crate::audio::panic_report().await?;
    plain_threads(program).await.er_report()?;
    returning_parent().await.er_report()?;
    failed_parent().await.er_report()?;
    decoder_grace().await.er_report()?;
    nested_group(false).await.er_report()?;
    nested_group(true).await.er_report()?;
    let booted = blocking_parent().await.er_report()?;
    cancel_import().await.er_report()?;

    let result = shared_check().await.er_report()?;
    if crate::STARTS.load(Ordering::SeqCst) != 1 {
        return Err("a worker ran main again".into());
    }

    Ok(format!(
        "{result}. Raw worker booted while parent blocked: {booted}"
    ))
}

pub fn result_channel<T>() -> (impl FnOnce(T), oneshot::Receiver<T>) {
    let (send, received) = oneshot::channel();
    let on_result = move |result| {
        let _ = send.send(result);
    };

    (on_result, received)
}

#[derive(Er)]
struct ParentErr {
    msg: &'static str,
}
async fn returning_parent() -> ErResult<(), ParentErr> {
    let (started, running) = oneshot::channel();
    let (cleaned, mut cleanup) = result_channel();
    let (on_result, returned) = result_channel();
    let _parent = aktor_browser_thread(AktorBrowserThread {
        name: "returning parent".into(),
        hand_over: (),
        body: AktorThreadBody::EventLoop(async move |_, _| -> ErResult<(), ParentErr> {
            aktor_browser_thread_tied(AktorBrowserThread {
                name: "slow cleanup".into(),
                hand_over: (),
                body: AktorThreadBody::EventLoop(async move |_, stop| -> ErResult<(), ParentErr> {
                    let _ = started.send(());
                    if aktor_browser_sleep(Duration::from_secs(60)).await
                        == AktorThreadState::Running
                        || !stop.is_stopping()
                    {
                        er_bail!("cleanup worker woke before stop");
                    }

                    gloo_timers::future::TimeoutFuture::new(20).await;
                    Ok(())
                }),
                on_result: cleaned,
            })
            .er("start cleanup worker")?;

            running.await.er("cleanup worker never ran")
        }),
        on_result,
    })
    .er("start parent")?;

    returned.await.er_flat().er("returning parent")?;
    cleanup
        .try_recv()
        .er_flat()
        .er("parent ended before cleanup")
}

async fn decoder(wait: oneshot::Receiver<()>) -> ErResult<AktorThreadOwner, ParentErr> {
    let (started, running) = oneshot::channel();
    let owner = aktor_browser_thread(AktorBrowserThread {
        name: "decoder".into(),
        hand_over: (),
        body: AktorThreadBody::EventLoop(async move |_, _| {
            let _ = started.send(());
            let _ = wait.await;
        }),
        on_result: |result| result.unwrap(),
    })
    .er("start decoder")?;

    running.await.er("decoder never ran")?;
    Ok(owner)
}

async fn failed_parent() -> ErResult<(), ParentErr> {
    #[derive(Clone, Copy)]
    enum Failure {
        Returned,
        Panic,
        Wait,
        DuringClose,
        GroupClose,
    }

    for failure in [
        Failure::Returned,
        Failure::Panic,
        Failure::Wait,
        Failure::DuringClose,
        Failure::GroupClose,
    ] {
        let (release, wait) = oneshot::channel();
        let (on_result, returned) = result_channel();
        let parent = aktor_browser_thread(AktorBrowserThread {
            name: "failing parent".into(),
            hand_over: (),
            body: AktorThreadBody::EventLoop(async move |_, _| -> ErResult<(), ParentErr> {
                let _decoder = match failure {
                    Failure::GroupClose => None,
                    Failure::Returned | Failure::Panic | Failure::Wait | Failure::DuringClose => {
                        Some(decoder(wait).await?)
                    }
                };

                match failure {
                    Failure::Returned => er_bail!("parent refused"),
                    Failure::Panic => panic!("parent panicked before close"),
                    Failure::Wait => {
                        let (_sender, mut frames) = aktor_slot::<()>();
                        let _ = frames.wait();
                    }
                    Failure::DuringClose => aktor_browser_thread_tied(AktorBrowserThread {
                        name: "closing worker".into(),
                        hand_over: (),
                        body: AktorThreadBody::EventLoop(async |_, stop| stop.stopped().await),
                        on_result: |_| panic!("parent panicked during close"),
                    })
                    .er("start closing worker")?,
                    Failure::GroupClose => {
                        fn on_close(_: AktorShutdownReport) {
                            panic!("nested on_close panicked");
                        }

                        let _group = aktor_main(AktorMainSetup {
                            start: async |app| app.start(setup("nested", open, close), ()).await,
                            on_close,
                            grace: Duration::from_secs(2),
                        })
                        .await
                        .er("start nested group")?;
                    }
                }

                Ok(())
            }),
            on_result,
        })
        .er("start failing parent")?;

        let end = returned.await.er("lost parent result")?;
        let closed = js_sys::Promise::from(parent.close_now());
        let _ = release.send(());
        if closed.await.is_err() {
            er_bail!("worker failure rejected the close promise");
        }

        match (failure, &end) {
            (Failure::Returned, Err((AktorThreadError::Application(_), report)))
                if report.contains("parent refused") => {}
            (Failure::Wait, Err((AktorThreadError::Failed, report)))
                if report.contains("next().await") => {}
            (Failure::Panic, Err((AktorThreadError::Failed, report)))
                if report.contains("failing parent")
                    && report.contains("parent panicked before close") => {}
            (Failure::DuringClose, Err((AktorThreadError::Failed, report)))
                if report.contains("parent panicked during close") => {}
            (Failure::GroupClose, Err((AktorThreadError::Failed, report)))
                if report.contains("nested on_close panicked") => {}
            _ => er_bail!("lost parent failure", end),
        }
    }

    Ok(())
}

async fn decoder_grace() -> ErResult<(), ParentErr> {
    let before = CLEANED.load(Ordering::SeqCst);
    let (release, wait) = oneshot::channel();
    let painter = AktorNew {
        name: "painter".into(),
        kind: AktorKind::BrowserThread(AktorStuck::Kill),
        start: AktorStart::Try(async move || decoder(wait).await),
        end: (),
    };
    let actors = aktor_main(AktorMainSetup {
        start: async |app| -> ErResult<(), ParentErr> {
            app.start(setup("db", open, close), ())
                .await
                .er("start db")?;
            app.start(painter, ()).await.er("start painter")?;

            Ok(())
        },
        on_close: |_| {},
        grace: Duration::from_millis(300),
    })
    .await
    .er("start db and painter")?;

    let report = actors.close_now().await.to_string();
    let _ = release.send(());

    if !report.contains("decoder")
        || report.contains("painter")
        || CLEANED.load(Ordering::SeqCst) == before
    {
        er_bail!(ParentErr::new("decoder missed grace").er_save("report", report));
    }

    Ok(())
}

async fn nested_group(panics: bool) -> ErResult<(), ParentErr> {
    let closed = Arc::new(AtomicBool::new(false));
    let observed = closed.clone();
    let (on_result, returned) = result_channel();
    let parent = aktor_browser_thread(AktorBrowserThread {
        name: "group owner".into(),
        hand_over: (),
        body: AktorThreadBody::EventLoop(async move |_, _| -> ErResult<(), ParentErr> {
            let _group = aktor_main(AktorMainSetup {
                start: async |app| app.start(setup("nested", open, bad_cleanup), ()).await,
                on_close: async move |report: AktorShutdownReport| {
                    gloo_timers::future::TimeoutFuture::new(10).await;
                    let failed = report.to_string().contains("shared cleanup refused");
                    observed.store(failed, Ordering::Release);
                },
                grace: Duration::from_secs(2),
            })
            .await
            .er("start nested group")?;

            if panics {
                panic!("group owner panicked");
            }
            Ok(())
        }),
        on_result,
    })
    .er("start group owner")?;

    parent.wait_until_closed().await;
    let end = returned.await.er("lost group owner")?;
    if end.is_err() != panics {
        er_bail!("group owner", end);
    }
    if !closed.load(Ordering::Acquire) {
        er_bail!("lost nested on_close");
    }

    Ok(())
}

#[derive(Er)]
struct BlockingErr {
    msg: &'static str,
}
async fn blocking_parent() -> ErResult<bool, BlockingErr> {
    let booted = Arc::new(AtomicBool::new(false));
    let probe = booted.clone();
    let sleeping = Arc::new(AtomicUsize::new(0));
    let marker = sleeping.clone();
    let mut bell = AktorBell::new();
    let wake = std::task::Waker::from(bell.ringer());
    let (mut frames, mut newest) = aktor_slot();
    let (mut echo, mut echoed) = aktor_slot();

    let (on_result, returned) = result_channel();
    let parent = aktor_browser_thread(AktorBrowserThread {
        name: "blocking parent".into(),
        hand_over: (),
        body: AktorThreadBody::Blocking(move |_, stop| -> ErResult<(), BlockingErr> {
            probe.store(boot_while_blocked(), Ordering::Release);
            let nested = aktor_browser_thread(AktorBrowserThread {
                name: "nested worker".into(),
                hand_over: (),
                body: AktorThreadBody::Blocking(|_, _| ()),
                on_result: |_| panic!("callback after a failed start"),
            });
            if !matches!(nested, Err((_, report)) if report.contains("EventLoop")) {
                er_bail!("Blocking allowed a worker it cannot monitor");
            }

            for _ in 0..3 {
                if bell.wait_for(Duration::from_secs(5)) != AktorWait::Ready(()) {
                    er_bail!("missed the frame bell");
                }

                let AktorWait::Ready(frame) = newest.wait_for(Duration::ZERO) else {
                    er_bail!("missing frame at the deadline");
                };
                echo.send(frame);
            }

            mark_wait(wasm_bindgen::memory(), marker.as_ptr() as u32);
            let end = newest.wait_for(Duration::MAX);
            if end != AktorWait::Stopped || !stop.is_stopping() {
                er_bail!("slot wait returned before stop");
            }

            Ok(())
        }),
        on_result,
    })
    .er("start blocking parent")?;

    for frame in 1..=3 {
        frames.send(frame);
        wake.wake_by_ref();

        match echoed.next().await {
            Some(reply) if reply == frame => {}
            Some(_) => er_bail!("wrong frame on waking a blocking reader"),
            None => er_bail!("reader ended early", returned.await.er_flat()),
        }
    }

    let deadline = clock() + 5000.0;
    while sleeping.load(Ordering::Acquire) == 0 {
        if clock() >= deadline {
            er_bail!("reader never reached Atomics.wait");
        }

        gloo_timers::future::TimeoutFuture::new(1).await;
    }

    parent.close_now().await;
    returned.await.er_flat().er("blocked reader")?;
    drop(frames);

    Ok(booted.load(Ordering::Acquire))
}

#[derive(Er)]
struct CancelErr {
    msg: &'static str,
}
async fn cancel_import() -> ErResult<(), CancelErr> {
    set_program("data:text/javascript,await new Promise(() => {})");
    let (on_result, returned) = result_channel();
    let thread = aktor_browser_thread(AktorBrowserThread {
        name: "cancelled import".into(),
        hand_over: (),
        body: AktorThreadBody::Blocking(|_, _| ()),
        on_result,
    });
    restore_program();
    let thread = thread.er("start stalled import")?;

    thread.close_now();
    returned.await.er_flat().er("cancelled start")
}

#[derive(Er)]
struct PlainErr {
    msg: &'static str,
    #[er(default)]
    reply: Option<String>,
}
async fn plain_threads(program: String) -> ErResult<(), PlainErr> {
    busy_bell().await?;

    let mut bell = AktorBell::new();
    let (camera, mut frames) = aktor_slot_with::<()>(&bell);
    let (started, running) = oneshot::channel();
    let (on_result, painted) = result_channel();
    let painter = aktor_browser_thread(AktorBrowserThread {
        name: "painter".into(),
        hand_over: (echo_port(),),
        body: AktorThreadBody::EventLoop(async move |(port,), stop| -> ErResult<(), PlainErr> {
            if BINDINGS_URL.with(|url| url.as_string()).as_deref() != Some(program.as_str()) {
                er_bail!("worker imported a different bindings URL");
            }

            busy_bell().await?;

            let echo = wasm_bindgen_futures::JsFuture::from(round_trip(&port)).await;
            if !matches!(&echo, Ok(value) if value.as_f64() == Some(85.0)) {
                er_bail!(("port round trip", format!("{echo:?}")));
            }

            let (on_result, decoded) = result_channel();
            let decoder = aktor_browser_thread(AktorBrowserThread {
                name: "decoder".into(),
                hand_over: (),
                body: AktorThreadBody::Blocking(move |_, stop| -> std::io::Result<()> {
                    let mut bell = AktorBell::new();
                    let before = clock();
                    let end = bell.wait_for(Duration::from_millis(10));
                    if end != AktorWait::TimedOut || clock() - before < 9.0 {
                        return Err(std::io::Error::other("blocking bell deadline"));
                    }

                    let _ = started.send(());

                    if bell.wait() || !stop.is_stopping() {
                        return Err(std::io::Error::other("bell woke before stop"));
                    }

                    Err(std::io::Error::other("decoder stopped"))
                }),
                on_result,
            })
            .er("start decoder")?;

            let (rang, frame) =
                futures_util::future::join(bell.next(), frames.next_for(Duration::MAX)).await;
            if rang || frame != AktorWait::Stopped || !stop.is_stopping() {
                er_bail!("painter woke before stop");
            }

            drop(decoder);

            match decoded.await.er("lost decoder result")? {
                Err((AktorThreadError::Application(error), report))
                    if error.kind() == std::io::ErrorKind::Other
                        && report.contains("decoder stopped") =>
                {
                    Ok(())
                }
                other => er_bail!("decoder", other),
            }
        }),
        on_result,
    })
    .er("start painter")?;

    let ready = running.await;
    drop(painter);
    painted.await.er_flat().er("painter")?;
    drop(camera);

    ready.er("decoder never ran")
}

async fn busy_bell() -> ErResult<(), PlainErr> {
    let mut bell = AktorBell::new();
    let (mut slot, mut frames) = aktor_slot_with(&bell);
    let port = echo_port();
    let message = wasm_bindgen_futures::JsFuture::from(round_trip(&port));

    for frame in 0..64 {
        slot.send(frame);

        // A select! can drop next() here when another branch wins.
        if frame > 0 && bell.next().now_or_never().is_some() {
            er_bail!("busy bell skipped a browser turn");
        }

        if !bell.next().await {
            er_bail!("busy bell stopped early");
        }

        frames.take();
    }

    let reply = message
        .now_or_never()
        .er("busy bell blocked port messages")?;
    reply.er_val(|error| ("port round trip", format!("{error:?}")))?;

    if frames.next_for(Duration::from_millis(5)).await != AktorWait::TimedOut {
        er_bail!("async slot deadline");
    }

    let send = async {
        if aktor_browser_sleep(Duration::from_millis(5)).await == AktorThreadState::Running {
            slot.send(85);
        }
    };
    let (_, rang) = futures_util::future::join(send, bell.next_for(Duration::from_secs(5))).await;
    if rang != AktorWait::Ready(()) || frames.take() != Some(85) {
        er_bail!("lost the next frame after a timeout");
    }

    // Let the timer fire, then send and poll again in the same JS turn.
    // The Atomics.waitAsync callback can't have run yet.
    let mut next = pin!(frames.next_for(Duration::from_millis(1)));
    if next.as_mut().now_or_never().is_some() {
        er_bail!("empty slot didn't wait");
    }

    gloo_timers::future::TimeoutFuture::new(10).await;
    slot.send(86);
    if next.await != AktorWait::Ready(86) {
        er_bail!("timer beat a waiting frame");
    }

    Ok(())
}

#[derive(Er)]
pub struct CheckErr {
    pub msg: &'static str,
}
async fn shared_check() -> ErResult<String, CheckErr> {
    let before = CLEANED.load(Ordering::SeqCst);
    let actors = aktor_main(AktorMainSetup {
        start: async |app| -> ErResult<_, CheckErr> {
            let first = app.start(setup("first", open, close), ());
            let first = first.await.er("start first")?;

            let second = app.start(setup("second", open, close), ());
            let second = second.await.er("start second")?;

            Ok((first, second))
        },
        on_close: |_| {},
        grace: Duration::from_secs(5),
    })
    .await
    .er("start shared owners")?;
    let (first, second) = &*actors;
    if !instance(first).await.er("inspect instance")? {
        er_bail!("worker lost its WebAssembly.Instance");
    }

    let drops = Arc::new(AtomicUsize::new(0));
    let value = Payload {
        bytes: vec![19; 2 * 1024 * 1024],
        drops: drops.clone(),
    };
    let pointer = value.bytes.as_ptr();
    let value = forward(first, second.clone(), value)
        .await
        .er_flat()
        .er("forward payload")?;
    let value = echo(first, value).await.er("echo payload")?;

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
    er_all!("parallel owners", [left.er_flat(), right.er_flat()])?;

    let entered = Arc::new(AtomicBool::new(false));
    let release = Arc::new(AtomicBool::new(false));
    let running = hold(first, entered.clone(), release.clone()).push();

    while !entered.load(Ordering::Acquire) {
        gloo_timers::future::TimeoutFuture::new(1).await;
    }

    let mut queued = instance(first).into_future();
    assert!((&mut queued).now_or_never().is_none());
    assert!(set(first, 88).into_future().now_or_never().is_none());

    let (sender, _) = set(first, 1).latest();

    for value in 2..=1000 {
        sender.send(value);
    }

    drop(sender);

    // An ordinary read could overtake the update. A second latest call queues behind it.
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
pub async fn failures() -> Result<(), JsValue> {
    Ok(shared_failures().await.er_report()?)
}

#[derive(Er)]
struct FailuresErr {
    msg: &'static str,
    #[er(default)]
    mode: Option<u32>,
}
async fn shared_failures() -> ErResult<(), FailuresErr> {
    let (notify, callback) = oneshot::channel();
    let refused = setup("refused", refused, close);
    let startup = aktor_main(AktorMainSetup {
        start: async |app| app.start(refused, ()).await,
        on_close: move |_| notify.send(()).unwrap(),
        grace: Duration::from_secs(5),
    })
    .await;

    assert!(callback.await.is_err());
    match startup {
        Err((error, report))
            if matches!(&error, aktor::AktorStartError::Application(e) if e.to_string() == "shared startup refused")
                && report.matches("shared startup refused").count() == 1 => {}
        other => er_bail!("shared startup did not report completed rollback", other),
    }

    let entry =
        "data:text/javascript,if (!globalThis.document) throw new Error('ran the app twice')";
    let bindings = concat!(
        "data:text/javascript,",
        "export default function init(){};",
        "export function __aktor_thread_start(){};",
        "export function __aktor_thread_cancel(){};",
    );
    let broken = format!("{bindings}document.baseURI");
    let twice = format!("{bindings}if (!globalThis.document) await WebAssembly.instantiate()");
    let delayed = concat!(
        "data:text/javascript,let pending;",
        "export default function init(){",
        "return pending ||= new Promise(resolve => setTimeout(resolve, 10))",
        ".then(() => WebAssembly.instantiate(new Uint8Array()));",
        "}",
        "if (!globalThis.document) init();",
        "export function __aktor_thread_start(){};",
        "export function __aktor_thread_cancel(){};",
    );
    for (program, reason, hint) in [
        (entry, "Missing export", "globalThis.aktorProgram"),
        (&broken, "Could not load", "wasm-bindgen snippet"),
        (&twice, "tried to start Wasm", "in the worker"),
        (delayed, "tried to start Wasm", "in the worker"),
    ] {
        let (notify, callback) = oneshot::channel();
        set_program(program);
        let attempt = begin(aktor_main(AktorMainSetup {
            start: async |app| app.start(setup("bootstrap error", open, close), ()).await,
            on_close: move |_| notify.send(()).unwrap(),
            grace: Duration::from_secs(5),
        }));
        restore_program();
        let startup = attempt.await;

        assert!(callback.await.is_err());
        match startup {
            Err((AktorStartError::Failed, report))
                if report.contains(reason) && report.contains(hint) => {}
            Err(error) => er_bail!("shared worker bootstrap", error),
            Ok(_) => er_bail!("started the wrong JS module"),
        }
    }

    track_thread();
    let attempt = begin(aktor_main(AktorMainSetup {
        start: async |app| app.start(setup("script error", open, close), ()).await,
        on_close: |_| {},
        grace: Duration::from_secs(5),
    }));
    restore_worker();
    fail_thread("");

    match attempt.await {
        Err((_, report))
            if report.contains("worker-src")
                && !report.contains("aktorProgram")
                && !report.contains("Cleanup could not be confirmed")
                && !report.contains("final report was unavailable") => {}
        Err(error) => er_bail!("script error", error),
        Ok(_) => er_bail!("started without a worker script"),
    }

    let injected = "early worker error";
    for mode in 0u32..5 {
        let cleaned = CLEANED.load(Ordering::SeqCst);
        let end = if mode == 0 { bad_cleanup } else { close };
        let owner = setup("failure", open, end);
        let phase = match mode {
            3 => Some("AktorPhase::Call"),
            4 => Some("AktorPhase::Runner"),
            _ => None,
        };

        if phase.is_some() {
            track_thread();
        }

        let ready = aktor_main(AktorMainSetup {
            start: async |app| app.start(owner, ()).await,
            on_close: |_| {},
            grace: Duration::from_millis(300),
        })
        .await;

        if phase.is_some() {
            restore_worker();
        }

        let actors = ready.er("start failure owner")?;
        let mut abandoned = None;
        let release = Arc::new(AtomicBool::new(false));

        if mode == 1 {
            abandoned = Some(crash(&actors).push());
        } else if mode == 2 {
            let entered = Arc::new(AtomicBool::new(false));
            abandoned = Some(park(&actors, entered.clone()).push());

            while !entered.load(Ordering::Acquire) {
                gloo_timers::future::TimeoutFuture::new(1).await;
            }
        } else if mode == 3 {
            let entered = Arc::new(AtomicBool::new(false));
            abandoned = Some(hold(&actors, entered.clone(), release.clone()).push());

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
                er_bail!(
                    FailuresErr::new("worker error or phase missing", mode).er_save("report", text)
                );
            }

            match actors.completion().await {
                Err((_, report)) if report.contains(injected) => {}
                other => er_bail!("worker completion lost the injected error", other),
            }
        }

        if mode == 0 && report.to_string().matches("shared cleanup refused").count() != 1 {
            er_bail!(
                FailuresErr::new("shared cleanup returned", mode)
                    .er_save("report", report.to_string())
            );
        }
        if !report.failed() || (mode == 2 && CLEANED.load(Ordering::SeqCst) != cleaned) {
            er_bail!(
                FailuresErr::new("shared failure mode", mode).er_save("report", report.to_string())
            );
        }

        drop(abandoned);
    }

    stuck_calls().await.er("stuck calls")?;
    Ok(())
}

#[derive(Er)]
pub struct StuckCallsErr {
    pub msg: &'static str,
}
async fn stuck_calls() -> ErResult<(), StuckCallsErr> {
    for stuck in [AktorStuck::Kill, AktorStuck::Leave] {
        let grace_ms: u32 = match stuck {
            AktorStuck::Kill => 300,
            AktorStuck::Leave => 1000,
        };
        let owner = AktorNew {
            name: "stuck call".into(),
            kind: AktorKind::BrowserThread(stuck),
            start: AktorStart::Try(open),
            end: (),
        };
        let actors = aktor_main(AktorMainSetup {
            start: async |app| app.start(owner, ()).await,
            on_close: |_| {},
            grace: Duration::from_millis(grace_ms.into()),
        })
        .await
        .er("start stuck owner")?;
        let entered = Arc::new(AtomicBool::new(false));
        let release = Arc::new(AtomicBool::new(false));
        let reply = match stuck {
            AktorStuck::Kill => block(&actors, entered.clone(), release.clone()).push(),
            AktorStuck::Leave => hold(&actors, entered.clone(), release.clone()).push(),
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
                reply.await.er("late call")?;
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
pub async fn controls() -> Result<(), JsValue> {
    Ok(shared_controls().await.er_report()?)
}

#[derive(Er)]
pub struct ControlsErr {
    pub msg: &'static str,
}
async fn shared_controls() -> ErResult<(), ControlsErr> {
    let observer = aktor_main(AktorMainSetup {
        start: async |app| app.start(setup("observer", open, close), ()).await,
        on_close: |_| {},
        grace: Duration::from_secs(5),
    })
    .await
    .er("start observer")?;

    for (fail, overdue) in [(false, false), (true, false), (false, true)] {
        let cleaned = Arc::new(AtomicBool::new(false));
        let finished = cleaned.clone();
        let control = AktorNew {
            name: "control".into(),
            kind: AktorKind::BrowserThread(AktorStuck::Kill),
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
        };
        let actors = aktor_main(AktorMainSetup {
            start: async |app| app.start(control, ()).await,
            on_close: |_| {},
            grace: if overdue {
                Duration::from_millis(300)
            } else {
                Duration::from_secs(5)
            },
        })
        .await
        .er("start control")?;
        let observed = observe(&*observer, actors.wait_until_closed()).push();
        let (request, received) = oneshot::channel();
        stop(&actors, request).await.er("request stop")?;
        received.await.er("receive stop")?;
        let report = actors.close_now().await;
        let observed = observed.await.er("observe shutdown")?;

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
    let (done, report) = oneshot::channel();
    set_program(program);
    let started = begin(aktor_main(AktorMainSetup {
        start: async |app| {
            app.start(setup("cancelled bootstrap", open, close), ())
                .await
        },
        on_close: move |report| done.send(report).unwrap(),
        grace: Duration::from_millis(300),
    }));
    restore_program();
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
        let (release, wait) = oneshot::channel::<()>();
        let (closed, report) = oneshot::channel();
        let dropped = AktorNew {
            name: "dropped startup".into(),
            kind: AktorKind::BrowserThread(AktorStuck::Leave),
            start: AktorStart::Try(async move || {
                starting.store(true, Ordering::Release);
                if pending {
                    wait.await.unwrap();
                }
                open().await
            }),
            end: close,
        };
        let started = begin(aktor_main(AktorMainSetup {
            start: async |app| app.start(dropped, ()).await,
            on_close: move |report| closed.send(report).unwrap(),
            grace: Duration::from_secs(5),
        }));

        let deadline = clock() + 5000.0;
        while !entered.load(Ordering::Acquire) && clock() < deadline {
            gloo_timers::future::TimeoutFuture::new(1).await;
        }

        drop(started);

        if !entered.load(Ordering::Acquire) {
            er_bail!("shared initializer did not enter");
        }

        report
            .await
            .er("close callback")?
            .into_result()
            .er("dropped startup")?;
        assert!(release.is_closed());
        assert_eq!(
            CLEANED.load(Ordering::SeqCst),
            before + usize::from(!pending)
        );
    }

    Ok(())
}

#[wasm_bindgen]
pub async fn teardown_probe() -> Result<(), JsValue> {
    Ok(teardown().await.er_report()?)
}

#[derive(Er)]
pub struct TeardownErr {
    pub msg: &'static str,
}
async fn teardown() -> ErResult<(), TeardownErr> {
    use core::sync::atomic::AtomicU32;

    let markers = Arc::new([AtomicU32::new(0), AtomicU32::new(0)]);
    let retained = markers.clone();
    let probe = AktorNew {
        name: "teardown probe".into(),
        kind: AktorKind::BrowserThread(AktorStuck::Kill),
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
    };
    let actors = aktor_main(AktorMainSetup {
        start: async |app| app.start(probe, ()).await,
        on_close: |_| {},
        grace: Duration::from_secs(5),
    })
    .await
    .er("start teardown probe")?;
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
