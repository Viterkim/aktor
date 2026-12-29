use crate::runners::{capture_console_errors, take_console_errors};
use aktor::*;
use core::{
    convert::Infallible,
    future::{Ready, pending, ready},
    hint::spin_loop,
    pin::{Pin, pin},
    sync::atomic::{AtomicBool, AtomicUsize, Ordering},
    time::Duration,
};
use er::*;
use futures_util::{
    FutureExt,
    future::{Either, join, select},
};
use gloo_timers::future::TimeoutFuture;
use std::{
    cell::{Cell, RefCell},
    io,
    panic::AssertUnwindSafe,
    rc::Rc,
    sync::Arc,
    task::Waker,
};
use tokio::sync::oneshot;
use wasm_bindgen::prelude::*;
use wasm_bindgen_futures::{JsFuture, spawn_local};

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

export function onPage() {
    return typeof document !== 'undefined';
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

export function leaveUncaught() {
    Promise.reject(new Error('nobody awaited this'));
    setTimeout(() => { throw new Error('thrown in a callback'); });
}

export function failThread(message) {
    trackedWorker.dispatchEvent(new ErrorEvent('error', { message }));
}
"#)]
extern "C" {
    #[wasm_bindgen(js_name = onPage)]
    pub fn on_page() -> bool;
    #[wasm_bindgen(js_name = setProgram)]
    fn set_program(program: &str);
    #[wasm_bindgen(js_name = restoreProgram)]
    fn restore_program();
    #[wasm_bindgen(js_name = markWait)]
    fn mark_wait(memory: JsValue, address: u32);
    #[wasm_bindgen(js_name = echoPort)]
    pub fn echo_port() -> web_sys::MessagePort;
    #[wasm_bindgen(js_name = roundTrip)]
    pub fn round_trip(port: &web_sys::MessagePort) -> js_sys::Promise;
    #[wasm_bindgen(js_name = trackThread)]
    fn track_thread();
    #[wasm_bindgen(js_name = restoreWorker)]
    fn restore_worker();
    #[wasm_bindgen(js_name = leaveUncaught)]
    fn leave_uncaught();
    #[wasm_bindgen(js_name = failThread)]
    fn fail_thread(message: &str);
}

static CLEANED: AtomicUsize = AtomicUsize::new(0);

thread_local! {
    static MARK: Cell<u32> = const { Cell::new(0) };
}

#[derive(ErFormat)]
pub struct JsThrown {
    pub message: String,
}
impl From<JsValue> for JsThrown {
    fn from(thrown: JsValue) -> Self {
        let message = match thrown.dyn_into::<js_sys::Error>() {
            Ok(error) => error.to_string().into(),
            Err(thrown) => thrown.as_string().unwrap_or_else(|| format!("{thrown:?}")),
        };

        Self { message }
    }
}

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
async fn forward(_: &State, other: Aktor<State>, input: Payload) -> Payload {
    echo(&other, input).await
}

#[aktor]
fn set(state: &mut State, value: u32) -> u32 {
    state.0.replace(value)
}

#[aktor]
async fn hold(_: &State, entered: Arc<AtomicBool>, release: Arc<AtomicBool>) {
    entered.store(true, Ordering::Release);

    while !release.load(Ordering::Acquire) {
        TimeoutFuture::new(1).await;
    }
}

#[aktor]
async fn park(_: &State, entered: Arc<AtomicBool>) {
    entered.store(true, Ordering::Release);
    pending().await
}

#[aktor]
async fn block(_: &State, entered: Arc<AtomicBool>, release: Arc<AtomicBool>) {
    entered.store(true, Ordering::Release);

    while !release.load(Ordering::Acquire) {
        spin_loop();
    }
}

#[aktor]
async fn uncaught(_: &State) -> u32 {
    leave_uncaught();
    let _ = aktor_browser_sleep(Duration::from_millis(50)).await;
    85
}

#[aktor]
async fn observe(_: &State, closing: AktorClosing) -> bool {
    closing.await.is_err()
}

#[aktor]
async fn parallel(_: &State, entered: Arc<AtomicUsize>) -> Result<(), String> {
    entered.fetch_add(1, Ordering::SeqCst);
    let deadline = js_sys::Date::now() + 5000.0;

    while entered.load(Ordering::SeqCst) != 2 {
        if js_sys::Date::now() > deadline {
            return Err("owners could not run concurrently".into());
        }

        spin_loop();
    }

    Ok(())
}

type Opened = Ready<Result<State, (io::Error, String)>>;

fn open() -> Opened {
    ready(Ok(State(Rc::new(Cell::new(0)))))
}

fn close(state: State) -> Result<(), (io::Error, String)> {
    CLEANED.fetch_add(1, Ordering::SeqCst);
    drop(state);
    Ok(())
}

fn setup(
    name: &str,
    start: fn() -> Opened,
    end: fn(State) -> Result<(), (io::Error, String)>,
) -> impl AktorTryDefinition<Aktor<State>, io::Error> {
    AktorNew {
        name: name.into(),
        kind: AktorKind::BrowserThread,
        start: AktorStart::Try(start),
        end,
    }
    .capacity(1)
}

#[track_caller]
fn start_actor(
    actor: impl AktorTryDefinition<Aktor<State>, io::Error>,
    on_close: impl FnOnce(AktorClosed) + 'static,
) -> impl Future<Output = Result<AktorMain<Aktor<State>>, (AktorStartError<io::Error>, String)>> {
    aktor_main(AktorMainSetup {
        start: async |app| app.start(actor, ()).await,
        on_failure: Box::new(|(_, report)| eprintln!("{report}")),
        on_close: Box::new(on_close),
        process: AktorProcess::KeepRunning,
        grace: AktorLimit::For(Duration::from_secs(5)),
    })
}

fn begin<F: Future>(starting: F) -> Pin<Box<F>> {
    let mut starting = Box::pin(starting);
    assert!(starting.as_mut().now_or_never().is_none());
    starting
}

#[wasm_bindgen]
pub async fn check(program: String) -> Result<String, JsValue> {
    AssertUnwindSafe(checks(program)).await
}

async fn checks(program: String) -> Result<String, JsValue> {
    // Run this first or another test can install the panic hook for us.
    crate::audio::panic_report().await?;
    plain_threads(program).await.er_report()?;
    failed_threads().await.er_report()?;
    uncaught_js().await.er_report()?;
    broken_ends().await.er_report()?;
    drop_own_handle().await.er_report()?;
    hung_work().await.er_report()?;
    without_app().await.er_report()?;
    stopped_early().await.er_report()?;
    nested_app().await.er_report()?;
    warm_workers().await.er_report()?;
    opened_store().await.er_report()?;
    blocking_reader().await.er_report()?;
    cancel_import().await.er_report()?;

    let result = shared_check().await.er_report()?;
    if crate::STARTS.load(Ordering::SeqCst) != 1 {
        return Err("a worker ran main again".into());
    }

    Ok(result)
}

pub fn empty_app() -> AktorMain {
    aktor_app(AktorAppSetup {
        on_failure: Box::new(|(_, report)| eprintln!("{report}")),
        on_close: Box::new(|_| {}),
        grace: AktorLimit::For(Duration::from_secs(5)),
        process: AktorProcess::KeepRunning,
    })
}

fn app_with_reports() -> (AktorMain, Rc<RefCell<String>>) {
    let reports = Rc::new(RefCell::new(String::new()));
    let failures = reports.clone();
    let app = aktor_app(AktorAppSetup {
        on_failure: Box::new(move |(_, report)| failures.borrow_mut().push_str(&report)),
        on_close: Box::new(|_| {}),
        grace: AktorLimit::For(Duration::from_secs(5)),
        process: AktorProcess::KeepRunning,
    });

    (app, reports)
}

pub fn thread(name: &str, at_stop: AktorAtStop) -> AktorThreadSetup {
    AktorThreadSetup {
        name: name.into(),
        kind: AktorThreadKind::Browser,
        stops: AktorStops::WhenDropped,
        if_it_ends: AktorIfItEnds::OwnerGoesOn,
        at_stop,
    }
}

pub fn thread_async(name: &str, at_stop: AktorAtStop) -> AktorThreadAsyncSetup {
    AktorThreadAsyncSetup {
        name: name.into(),
        kind: AktorThreadAsyncKind::Browser,
        stops: AktorStops::WhenDropped,
        if_it_ends: AktorIfItEnds::OwnerGoesOn,
        at_stop,
    }
}

#[derive(Er)]
struct FailedErr {
    msg: &'static str,
}
async fn failed_threads() -> ErResult<(), FailedErr> {
    #[derive(Clone, Copy)]
    enum Failure {
        Returned,
        Panic,
        Trap,
        Throw,
        Callback,
        Draw,
        Wait,
        End,
    }

    let (app, reports) = app_with_reports();
    let aborts = cfg!(panic = "abort");

    for (failure, expected, ends_on_page) in [
        (Failure::Returned, Some("work refused"), false),
        (Failure::Panic, Some("work panicked"), aborts),
        (Failure::Trap, Some("unreachable"), true),
        (Failure::Throw, Some("thrown by JS"), aborts),
        (Failure::Callback, Some("callback panicked"), aborts),
        (Failure::Draw, Some("draw panicked"), aborts),
        (Failure::Wait, Some("next().await"), aborts),
        (Failure::End, None, false),
    ] {
        let (ending, ended) = oneshot::channel();
        let work = aktor_thread_async(
            &app,
            thread_async("failing work", AktorAtStop::CanBeCut),
            async move |_| -> ErResult<(), FailedErr> {
                match failure {
                    Failure::Returned => er_bail!("work refused"),
                    Failure::Panic => panic!("work panicked"),
                    Failure::Trap => core::arch::wasm32::unreachable(),
                    Failure::Throw => wasm_bindgen::throw_str("thrown by JS"),
                    Failure::Callback => js_sys::Array::of1(&JsValue::NULL)
                        .for_each(&mut |_, _, _| panic!("callback panicked")),
                    Failure::Draw => aktor_browser_frames(|_| panic!("draw panicked")).await,
                    Failure::Wait => {
                        let (_sender, mut frames) = aktor_slot::<()>();
                        let woke = frames.wait();
                        er_bail!("wait came back on an event loop", format!("{woke:?}"))
                    }
                    Failure::End => {}
                }
                Ok(())
            },
            move |went| {
                let _ = ending.send((on_page(), went));

                match failure {
                    Failure::End => panic!("end panicked"),
                    Failure::Returned
                    | Failure::Panic
                    | Failure::Trap
                    | Failure::Throw
                    | Failure::Callback
                    | Failure::Draw
                    | Failure::Wait => {}
                }
            },
        );
        work.wait_until_closed().await;

        let (ended_on_page, went) = ended.await.er("end never ran")?;
        let matches = match (went.report(), expected) {
            (Some(report), Some(message)) => report.contains(message),
            (None, None) => true,
            (Some(_), None) | (None, Some(_)) => false,
        };
        if !matches || ended_on_page != ends_on_page {
            er_bail!("lost work failure", format!("{went:?}"));
        }
    }

    app.close_now().await.er("close app")?;
    let report = reports.take();
    if !report.contains("end panicked") {
        er_bail!("lost the panic in end", report);
    }
    Ok(())
}

#[derive(Er)]
struct UncaughtErr {
    msg: &'static str,
}
async fn uncaught_js() -> ErResult<(), UncaughtErr> {
    let unwinds = cfg!(panic = "unwind");
    let app = empty_app();
    let work = aktor_thread_async(
        &app,
        thread_async("leaves a rejection", AktorAtStop::CanBeCut),
        async |_| {
            leave_uncaught();
            let _ = aktor_browser_sleep(Duration::from_millis(50)).await;
            AktorDone(85)
        },
        AktorReturn,
    );
    match work.answer.await {
        Ok(85) if unwinds => {}
        Err((AktorWentError::Crashed, _)) if !unwinds => {}
        other => er_bail!("work with a rejection", format!("{other:?}")),
    }
    app.close_now().await.er("close app")?;

    let cleaned = CLEANED.load(Ordering::SeqCst);
    let actor = start_actor(setup("rejects", open, close), |_| {})
        .await
        .er("start actor")?;
    let answer = uncaught(&actor).push();
    match select(answer, pin!(actor.closed())).await {
        Either::Left((85, _)) if unwinds => {}
        Either::Right(_) if !unwinds => {}
        Either::Left(_) | Either::Right(_) => er_bail!("an actor's call with a rejection"),
    }
    let closed = actor.close_now().await;
    let cleanups = CLEANED.load(Ordering::SeqCst) - cleaned;
    if closed.is_ok() != unwinds || cleanups != usize::from(unwinds) {
        er_bail!("actor with a rejection", format!("{closed:?}"));
    }
    Ok(())
}

#[derive(Er)]
struct BrokenEndsErr {
    msg: &'static str,
}
async fn broken_ends() -> ErResult<(), BrokenEndsErr> {
    let (app, reports) = app_with_reports();
    let panics = aktor_thread(
        &app,
        thread("end panics", AktorAtStop::CanBeCut),
        |_| MARK.set(5),
        |_| -> () { panic!("end broke") },
    );
    panics.wait_until_closed().await;
    if mark(&app, 6).await.er("mark after a broken end")? == 5 {
        er_bail!("used a worker again whose `end` broke");
    }

    let traps = aktor_thread(
        &app,
        thread("end traps", AktorAtStop::CanBeCut),
        |_| -> ErResult<(), FailedErr> { er_bail!("disk full") },
        |_| -> () { core::arch::wasm32::unreachable() },
    );
    traps.wait_until_closed().await;

    app.close_now().await.er("close app")?;
    let report = reports.take();
    if !report.contains("disk full") || !report.contains("unreachable") {
        er_bail!("lost what the body said before its `end` trapped", report);
    }
    Ok(())
}

#[derive(Er)]
struct DroppedInsideErr {
    msg: &'static str,
}
async fn drop_own_handle() -> ErResult<(), DroppedInsideErr> {
    let app = empty_app();
    let (send, handle) = oneshot::channel::<AktorWorkHandle>();
    let work = aktor_thread_async(
        &app,
        thread_async("stops itself", AktorAtStop::CanBeCut),
        async move |_| -> ErResult<bool, DroppedInsideErr> {
            drop(handle.await.er("never got its handle")?);

            Ok(AktorBell::new().next().await)
        },
        AktorReturn,
    );

    if send.send(work.handle).is_err() {
        er_bail!(
            "work ended before it got its handle",
            format!("{:?}", work.answer.await)
        );
    }
    match work.answer.await {
        Ok(false) => {}
        other => er_bail!("bell after its own drop", format!("{other:?}")),
    }

    app.close_now().await.er("close app")?;
    Ok(())
}

#[derive(Er)]
struct WithoutAppErr {
    msg: &'static str,
}
async fn without_app() -> ErResult<(), WithoutAppErr> {
    capture_console_errors();
    let beside = aktor_beside(
        "beside",
        || -> Infallible {
            let rang = AktorBell::new().wait_for(Duration::from_millis(5));
            panic!("{rang:?}");
        },
        AktorReturn,
    );
    let went = beside.answer.await;
    let printed = take_console_errors();
    if !printed.is_empty() {
        er_bail!("the answer had it and the console too", printed.join("\n"));
    }
    match went {
        Err((AktorWentError::Crashed, _)) => {}
        other => er_bail!("beside didn't wait and panic", format!("{other:?}")),
    }

    let own = aktor_own_runner(AktorOwnRunnerSetup {
        on_close: Box::new(|_| {}),
        grace: AktorLimit::For(Duration::from_secs(5)),
        at_drop: AktorAtDrop::DontWait,
    });
    let save = AktorThreadSetup {
        stops: AktorStops::OnlyWithOwner,
        ..thread("save", AktorAtStop::MustFinish)
    };
    let save = aktor_thread(
        &own,
        save,
        move |_| while AktorBell::new().wait() {},
        AktorReturn,
    );

    drop(own);
    match save.answer.await {
        Ok(()) => Ok(()),
        other => er_bail!("the save slept through the stop", format!("{other:?}")),
    }
}

#[derive(Er)]
struct HungErr {
    msg: &'static str,
}
async fn hung_work() -> ErResult<(), HungErr> {
    let before = CLEANED.load(Ordering::SeqCst);
    let app = start_actor(setup("db", open, close), |_| {})
        .await
        .er("start db")?;

    let (started, running) = oneshot::channel();
    let release = Arc::new(AtomicBool::new(false));
    let released = release.clone();
    let decoder = aktor_thread(
        &app,
        thread("decoder", AktorAtStop::MustFinish),
        move |_| {
            let _ = started.send(());

            while !released.load(Ordering::Acquire) {
                spin_loop();
            }
        },
        AktorReturn,
    );
    running.await.er("decoder never ran")?;

    let report = format!("{:?}", app.close_now().await);
    let result = decoder.answer.await;
    release.store(true, Ordering::Release);

    if !report.contains("decoder") || CLEANED.load(Ordering::SeqCst) != before {
        er_bail!("expected a hung decoder and no database cleanup", report);
    }

    match result {
        Err((AktorWentError::StillRunning, _)) => Ok(()),
        other => er_bail!("hung decoder didn't fail", format!("{other:?}")),
    }
}

#[derive(Er)]
struct StoppedEarlyErr {
    msg: &'static str,
}
async fn stopped_early() -> ErResult<(), StoppedEarlyErr> {
    let app = empty_app();
    let saved = Arc::new(AtomicBool::new(false));
    let save = saved.clone();
    drop(aktor_thread(
        &app,
        thread("save", AktorAtStop::MustFinish),
        move |_| save.store(true, Ordering::SeqCst),
        |_| {},
    ));

    let (drawn, first_frame) = oneshot::channel();
    let painter = aktor_thread_async(
        &app,
        thread_async("painter", AktorAtStop::CanBeCut),
        async move |_| -> Infallible {
            let _ = aktor_browser_sleep(Duration::from_millis(1)).await;
            let _ = drawn.send(());

            loop {
                let _ = aktor_browser_sleep(Duration::from_millis(1)).await;
            }
        },
        AktorReturn,
    );
    first_frame.await.er("painter never drew")?;

    app.close_now().await.er("close app")?;
    if !saved.load(Ordering::SeqCst) {
        er_bail!("the save never ran");
    }
    match painter.answer.await {
        Err((AktorWentError::Stopped, _)) => Ok(()),
        other => er_bail!("painter ignored the stop", format!("{other:?}")),
    }
}

#[derive(Er)]
struct NestedErr {
    msg: &'static str,
}
async fn nested_app() -> ErResult<(), NestedErr> {
    let app = empty_app();
    let owner = aktor_thread_async(
        &app,
        thread_async("app owner", AktorAtStop::MustFinish),
        async |_| -> ErResult<String, NestedErr> {
            let nested = start_actor(setup("nested", open, bad_cleanup), |_| {})
                .await
                .er("start nested app")?;

            Ok(format!("{:?}", nested.close_now().await))
        },
        AktorReturn,
    );

    let Ok(report) = owner.answer.await else {
        er_bail!("app owner");
    };
    if !report.contains("shared cleanup refused") {
        er_bail!("nested app lost its report", report);
    }

    app.close_now().await.er("close app")?;
    Ok(())
}

#[derive(Er)]
struct WarmErr {
    msg: &'static str,
    #[er(default)]
    mark: Option<u32>,
}
async fn mark(app: &AktorMain, value: u32) -> ErResult<u32, WarmErr> {
    let marks = aktor_thread(
        app,
        thread("mark", AktorAtStop::MustFinish),
        move |_| AktorDone(MARK.replace(value)),
        AktorReturn,
    );

    match marks.answer.await {
        Ok(marked) => Ok(marked),
        other => er_bail!("mark a worker", format!("{other:?}")),
    }
}

async fn warm_workers() -> ErResult<(), WarmErr> {
    let app = empty_app();

    mark(&app, 1).await?;
    let found = mark(&app, 2).await?;
    if found != 1 {
        er_bail!(("opened a new worker next to an idle one", found));
    }

    let fails = aktor_thread(
        &app,
        thread("fails", AktorAtStop::MustFinish),
        |_| {
            MARK.set(9);
            Err::<(), _>(io::Error::other("import failed"))
        },
        |_| {},
    );
    fails.wait_until_closed().await;

    let found = mark(&app, 2).await?;
    if found == 9 {
        er_bail!("reused a worker whose body failed");
    }

    let (release, held) = oneshot::channel::<()>();
    let background_task = aktor_thread_async(
        &app,
        thread_async("leaves a task", AktorAtStop::MustFinish),
        async move |_| {
            MARK.set(3);
            spawn_local(async move { drop(held.await) });
        },
        |_| {},
    );
    background_task.wait_until_closed().await;

    let found = mark(&app, 4).await?;
    if found == 3 {
        er_bail!("reused a worker that still had a task");
    }
    if release.send(()).is_err() {
        er_bail!("lost the task a body left behind");
    }

    app.close_now().await.er("close app")?;
    Ok(())
}

#[derive(Er)]
struct OpenedErr {
    msg: &'static str,
}
async fn opened_store() -> ErResult<(), OpenedErr> {
    let store = AktorNew {
        name: "store".into(),
        kind: AktorKind::BrowserThread,
        start: AktorStart::TryOpened(async || {
            Ok::<_, io::Error>(AktorOpened {
                state: State(Rc::new(Cell::new(85))),
                opened: 3_usize,
            })
        }),
        end: (),
    };
    let app = aktor_main(AktorMainSetup {
        start: async |app| app.start(store, ()).await,
        on_failure: Box::new(|(_, report)| eprintln!("{report}")),
        on_close: Box::new(|_| {}),
        process: AktorProcess::KeepRunning,
        grace: AktorLimit::For(Duration::from_secs(5)),
    })
    .await
    .er("open the store")?;
    let (store, rows) = &*app;
    if (set(store, 0).await, *rows) != (85, 3) {
        er_bail!("the store or what it opened with got lost");
    }
    app.close_now().await.er("close the store")?;
    Ok(())
}

#[derive(Er)]
struct BlockingErr {
    msg: &'static str,
}
async fn blocking_reader() -> ErResult<(), BlockingErr> {
    let app = empty_app();
    let inside = app.clone();
    let sleeping = Arc::new(AtomicUsize::new(0));
    let marker = sleeping.clone();
    let mut bell = AktorBell::new();
    let wake = Waker::from(bell.ringer());
    let (mut frames, mut newest) = aktor_slot();
    let (mut echo, mut echoed) = aktor_slot();

    let reader = aktor_thread(
        &app,
        thread("blocking reader", AktorAtStop::CanBeCut),
        move |_| -> ErResult<(), BlockingErr> {
            let (mut decoded, mut decoder_frames) = aktor_slot();
            let decoder = aktor_thread(
                &inside,
                thread("decoder", AktorAtStop::MustFinish),
                move |_| {
                    decoded.send(85);
                },
                |_| {},
            );
            if decoder_frames.wait_for(Duration::from_secs(5)) != AktorWait::Ready(85) {
                er_bail!("a thread couldn't start another one");
            }
            drop(decoder);

            for _ in 0..3 {
                if bell.wait_for(Duration::from_secs(5)) != AktorRang::Yes {
                    er_bail!("missed the frame bell");
                }

                let AktorWait::Ready(frame) = newest.wait_for(Duration::ZERO) else {
                    er_bail!("missing frame at the deadline");
                };
                echo.send(frame);
            }

            mark_wait(wasm_bindgen::memory(), marker.as_ptr() as u32);
            if newest.wait_for(Duration::MAX) != AktorWait::Stopped {
                er_bail!("slot wait returned before stop");
            }

            Ok(())
        },
        AktorReturn,
    );

    for frame in 1..=3 {
        frames.send(frame);
        wake.wake_by_ref();

        match echoed.next().await {
            AktorWait::Ready(reply) if reply == frame => {}
            AktorWait::WriterGone => {
                er_bail!("reader ended early", format!("{:?}", reader.answer.await))
            }
            other @ (AktorWait::Ready(_) | AktorWait::TimedOut | AktorWait::Stopped) => {
                er_bail!(
                    "wrong frame on waking a blocking reader",
                    format!("{other:?}")
                )
            }
        }
    }

    let deadline = clock() + 5000.0;
    while sleeping.load(Ordering::Acquire) == 0 {
        if clock() >= deadline {
            er_bail!("reader never reached Atomics.wait");
        }

        TimeoutFuture::new(1).await;
    }

    drop(reader.handle.close_now());
    match reader.answer.await {
        Ok(()) => {}
        other => er_bail!("blocked reader", format!("{other:?}")),
    }
    drop(frames);

    app.close_now().await.er("close app")?;
    Ok(())
}

#[derive(Er)]
struct CancelErr {
    msg: &'static str,
}
async fn cancel_import() -> ErResult<(), CancelErr> {
    let app = empty_app();
    set_program("data:text/javascript,await new Promise(() => {})");
    let stalled = aktor_thread(
        &app,
        thread("cancelled import", AktorAtStop::CanBeCut),
        |_| (),
        AktorReturn,
    );
    restore_program();

    drop(stalled.handle.close_now());
    match stalled.answer.await {
        Err((AktorWentError::Stopped, _)) => {}
        other => er_bail!("cancelled start", format!("{other:?}")),
    }

    app.close_now().await.er("close app")?;
    Ok(())
}

#[derive(Er)]
struct PlainErr {
    msg: &'static str,
    #[er(default)]
    thrown: Option<JsThrown>,
}
async fn plain_threads(program: String) -> ErResult<(), PlainErr> {
    busy_bell().await?;

    let app = empty_app();
    let inside = app.clone();
    let (started, running) = oneshot::channel();
    let ticket = aktor_ticket(echo_port()).er("ticket for a port")?;
    let painter = aktor_thread_async(
        &app,
        thread_async("painter", AktorAtStop::MustFinish),
        async move |stop| -> ErResult<(), PlainErr> {
            if BINDINGS_URL.with(|url| url.as_string()).as_deref() != Some(program.as_str()) {
                er_bail!("worker imported a different bindings URL");
            }

            busy_bell().await?;

            let port = ticket.take().await.er("take the port")?;
            let echo = JsFuture::from(round_trip(&port))
                .await
                .er_val(|thrown| ("port round trip", thrown))?;
            if echo.as_f64() != Some(85.0) {
                er_bail!("port sent something else back", format!("{echo:?}"));
            }

            let decoder = aktor_thread(
                &inside,
                thread("decoder", AktorAtStop::CanBeCut),
                move |_| -> io::Result<()> {
                    let mut bell = AktorBell::new();
                    let before = clock();
                    let end = bell.wait_for(Duration::from_millis(10));
                    if end != AktorRang::TimedOut || clock() - before < 9.0 {
                        return Err(io::Error::other("blocking bell deadline"));
                    }

                    let _ = started.send(());

                    if bell.wait() {
                        return Err(io::Error::other("bell woke before stop"));
                    }

                    Err(io::Error::other("decoder stopped"))
                },
                AktorReturn,
            );

            stop.stopped().await;
            drop(decoder.handle.close_now());
            match decoder.answer.await {
                Err((AktorWentError::Failed(error), report))
                    if error.kind() == io::ErrorKind::Other
                        && report.contains("decoder stopped") =>
                {
                    Ok(())
                }
                other => er_bail!("decoder", format!("{other:?}")),
            }
        },
        AktorReturn,
    );

    let ready = running.await;
    drop(painter.handle.close_now());
    match painter.answer.await {
        Ok(()) => {}
        other => er_bail!("painter", format!("{other:?}")),
    }
    ready.er("decoder never ran")?;

    app.close_now().await.er("close app")?;
    Ok(())
}

async fn busy_bell() -> ErResult<(), PlainErr> {
    let mut bell = AktorBell::new();
    let (mut slot, mut frames) = aktor_slot_with(&bell);
    let port = echo_port();
    let message = JsFuture::from(round_trip(&port));

    for frame in 0..64 {
        slot.send(frame);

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
    reply.er_val(|thrown| ("port round trip", thrown))?;

    if frames.next_for(Duration::from_millis(5)).await != AktorWait::TimedOut {
        er_bail!("async slot deadline");
    }

    let send = async {
        if aktor_browser_sleep(Duration::from_millis(5)).await {
            slot.send(85);
        }
    };
    let (_, rang) = join(send, bell.next_for(Duration::from_secs(5))).await;
    if rang != AktorRang::Yes || frames.take() != Some(85) {
        er_bail!("lost the next frame after a timeout");
    }

    let mut next = pin!(frames.next_for(Duration::from_millis(1)));
    if next.as_mut().now_or_never().is_some() {
        er_bail!("empty slot didn't wait");
    }

    TimeoutFuture::new(10).await;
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
            let first = app
                .start(setup("first", open, close), ())
                .await
                .er("start first")?;
            let second = app
                .start(setup("second", open, close), ())
                .await
                .er("start second")?;

            Ok((first, second))
        },
        on_failure: Box::new(|(_, report)| eprintln!("{report}")),
        on_close: Box::new(|_| {}),
        process: AktorProcess::KeepRunning,
        grace: AktorLimit::For(Duration::from_secs(5)),
    })
    .await
    .er("start shared owners")?;
    let (first, second) = &*actors;
    if !instance(first).await {
        er_bail!("worker lost its WebAssembly.Instance");
    }

    let drops = Arc::new(AtomicUsize::new(0));
    let value = Payload {
        bytes: vec![19; 2 * 1024 * 1024],
        drops: drops.clone(),
    };
    let pointer = value.bytes.as_ptr();
    let value = forward(first, second.clone(), value).await;
    let value = echo(first, value).await;

    if value.bytes.as_ptr() != pointer || value.bytes.iter().any(|byte| *byte != 19) {
        er_bail!("owned payload was copied or corrupted");
    }

    drop(value);

    if drops.load(Ordering::SeqCst) != 1 {
        er_bail!("owned payload was not dropped exactly once");
    }

    let entered = Arc::new(AtomicUsize::new(0));
    let (left, right) = join(
        parallel(first, entered.clone()).into_future(),
        parallel(second, entered).into_future(),
    )
    .await;
    er_all!("parallel owners", [left, right])?;

    let entered = Arc::new(AtomicBool::new(false));
    let release = Arc::new(AtomicBool::new(false));
    let running = hold(first, entered.clone(), release.clone()).push();

    while !entered.load(Ordering::Acquire) {
        TimeoutFuture::new(1).await;
    }

    let mut queued = instance(first).into_future();
    assert!((&mut queued).now_or_never().is_none());
    assert!(set(first, 88).into_future().now_or_never().is_none());

    let closing = actors.close_now();
    release.store(true, Ordering::Release);

    let replies = pin!(async {
        running.await;
        queued.await;
    });
    let closing = match select(replies, closing).await {
        Either::Left(((), closing)) => closing,
        Either::Right((closed, _)) => {
            er_bail!("calls lost during close", format!("{closed:?}"))
        }
    };

    let closed = closing.await;

    if closed.is_err() || CLEANED.load(Ordering::SeqCst) != before + 2 {
        er_bail!("shared cleanup", format!("{closed:?}"));
    }

    Ok("2 MiB owned round trip, same allocation, worker-to-worker calls, parallel owners and cleanup passed".into())
}

fn refused() -> Opened {
    ready(Err((
        io::Error::other("shared startup refused"),
        "shared startup refused".into(),
    )))
}

fn bad_cleanup(state: State) -> Result<(), (io::Error, String)> {
    drop(state);
    Err((
        io::Error::other("shared cleanup refused"),
        "shared cleanup refused".into(),
    ))
}

fn broken_cleanup(_: State) -> Result<(), (io::Error, String)> {
    panic!("shared cleanup panicked");
}

#[aktor]
async fn crash(_: &State) {
    panic!("shared operation panicked");
}

#[wasm_bindgen]
pub async fn failures() -> Result<(), JsValue> {
    Ok(AssertUnwindSafe(shared_failures()).await.er_report()?)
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
    let startup = start_actor(refused, move |_| notify.send(()).unwrap()).await;

    assert!(callback.await.is_err());
    match startup {
        Err((AktorStartError::Failed(error), report))
            if error.to_string() == "shared startup refused"
                && report.matches("shared startup refused").count() == 1 => {}
        other => er_bail!("shared startup did not report completed rollback", other),
    }

    let entry =
        "data:text/javascript,if (!globalThis.document) throw new Error('ran the app twice')";
    let bindings = concat!(
        "data:text/javascript,",
        "export default function init(){};",
        "export function __aktor_thread_run(){};",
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
        "export function __aktor_thread_run(){};",
    );
    for (program, reason, hint) in [
        (entry, "Missing export", "globalThis.aktorProgram"),
        (&broken, "Could not load", "wasm-bindgen snippet"),
        (&twice, "tried to start Wasm", "in the worker"),
        (delayed, "tried to start Wasm", "in the worker"),
    ] {
        let (notify, callback) = oneshot::channel();
        set_program(program);
        let attempt = begin(start_actor(
            setup("bootstrap error", open, close),
            move |_| notify.send(()).unwrap(),
        ));
        restore_program();
        let startup = attempt.await;

        assert!(callback.await.is_err());
        match startup {
            Err((AktorStartError::NeverRan, report))
                if report.contains(reason) && report.contains(hint) => {}
            Err(error) => er_bail!("shared worker bootstrap", error),
            Ok(_) => er_bail!("started the wrong JS module"),
        }
    }

    track_thread();
    let attempt = begin(start_actor(setup("script error", open, close), |_| {}));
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

    const END_ERROR: u32 = 0;
    const CALL_PANIC: u32 = 1;
    const STUCK_CALL: u32 = 2;
    const CALL_CRASH: u32 = 3;
    const RUNNER_CRASH: u32 = 4;
    const END_PANIC: u32 = 5;

    let injected = "early worker error";
    for mode in [
        END_ERROR,
        CALL_PANIC,
        STUCK_CALL,
        CALL_CRASH,
        RUNNER_CRASH,
        END_PANIC,
    ] {
        let cleaned = CLEANED.load(Ordering::SeqCst);
        let end = match mode {
            END_ERROR => bad_cleanup,
            END_PANIC => broken_cleanup,
            _ => close,
        };
        let owner = setup("failure", open, end);
        let phase = match mode {
            CALL_CRASH => Some("AktorPhase::Call"),
            RUNNER_CRASH => Some("AktorPhase::Runner"),
            _ => None,
        };

        if phase.is_some() {
            track_thread();
        }

        let ready = start_actor(owner, |_| {}).await;

        if phase.is_some() {
            restore_worker();
        }

        let actors = ready.er("start failure owner")?;
        let mut abandoned = None;
        let release = Arc::new(AtomicBool::new(false));

        if mode == CALL_PANIC {
            abandoned = Some(crash(&actors).push());
        } else if matches!(mode, STUCK_CALL | CALL_CRASH) {
            let entered = Arc::new(AtomicBool::new(false));
            abandoned = Some(if mode == STUCK_CALL {
                park(&actors, entered.clone()).push()
            } else {
                hold(&actors, entered.clone(), release.clone()).push()
            });

            while !entered.load(Ordering::Acquire) {
                TimeoutFuture::new(1).await;
            }
        }

        if phase.is_some() {
            fail_thread(injected);
        }

        let stopping = if mode == CALL_PANIC || phase.is_some() {
            actors.closed()
        } else {
            actors.close_now()
        };
        release.store(true, Ordering::Release);

        let closed = stopping.await;
        let failed = closed.is_err();
        let text = closed.err().map(|(_, report)| report).unwrap_or_default();

        if let Some(phase) = phase {
            let interrupted = text
                .lines()
                .zip(text.lines().skip(1))
                .any(|(source, cause)| {
                    source.contains(phase)
                        && (mode != CALL_CRASH || source.contains(hold::NAME))
                        && cause.contains(injected)
                });

            if !interrupted {
                er_bail!(("worker error or phase missing", mode), text);
            }
        }

        if mode == END_ERROR && text.matches("shared cleanup refused").count() != 1 {
            er_bail!(("shared cleanup returned", mode), text);
        }
        if mode == END_PANIC && text.contains("exceeded its shutdown grace") {
            er_bail!(("a panic in `end` took the grace", mode), text);
        }

        let ends = CLEANED.load(Ordering::SeqCst) - cleaned;
        if !failed
            || (mode == CALL_PANIC && ends != usize::from(cfg!(panic = "unwind")))
            || (mode == STUCK_CALL && ends != 0)
        {
            er_bail!(("shared failure mode", mode), text);
        }

        drop(abandoned);
    }

    blocked_call().await.er("blocked call")?;
    Ok(())
}

#[derive(Er)]
pub struct BlockedCallErr {
    pub msg: &'static str,
}
async fn blocked_call() -> ErResult<(), BlockedCallErr> {
    let owner = AktorNew {
        name: "stuck call".into(),
        kind: AktorKind::BrowserThread,
        start: AktorStart::Try(open),
        end: (),
    };
    let actors = aktor_main(AktorMainSetup {
        start: async |app| app.start(owner, ()).await,
        on_failure: Box::new(|(_, report)| eprintln!("{report}")),
        on_close: Box::new(|_| {}),
        process: AktorProcess::KeepRunning,
        grace: AktorLimit::For(Duration::ZERO),
    })
    .await
    .er("start stuck owner")?;

    let entered = Arc::new(AtomicBool::new(false));
    let release = Arc::new(AtomicBool::new(false));
    drop(block(&actors, entered.clone(), release.clone()).push());
    while !entered.load(Ordering::Acquire) {
        TimeoutFuture::new(1).await;
    }

    let closed = actors.close_now().await;
    release.store(true, Ordering::Release);
    if !closed.is_err_and(|(_, report)| report.contains("stuck call")) {
        er_bail!("blocked thread missing");
    }

    Ok(())
}

#[wasm_bindgen]
pub async fn bootstrap(program: String) -> Result<(), JsValue> {
    Ok(AssertUnwindSafe(dropped_startup(&program))
        .await
        .er_report()?)
}

#[wasm_bindgen]
pub async fn controls() -> Result<(), JsValue> {
    Ok(AssertUnwindSafe(shared_controls()).await.er_report()?)
}

#[derive(Er)]
pub struct ControlsErr {
    pub msg: &'static str,
}
async fn shared_controls() -> ErResult<(), ControlsErr> {
    let observer = start_actor(setup("observer", open, close), |_| {})
        .await
        .er("start observer")?;

    let control = AktorNew {
        name: "control".into(),
        kind: AktorKind::BrowserThread,
        start: AktorStart::Try(open),
        end: async |_: State| pending::<()>().await,
    };
    let actors = aktor_main(AktorMainSetup {
        start: async |app| app.start(control, ()).await,
        on_failure: Box::new(|(_, report)| eprintln!("{report}")),
        on_close: Box::new(|_| {}),
        process: AktorProcess::KeepRunning,
        grace: AktorLimit::For(Duration::from_millis(300)),
    })
    .await
    .er("start control")?;

    let failed = observe(&*observer, actors.closed()).push();
    let closed = actors.close_now().await;
    if !failed.await || closed.is_ok() {
        er_bail!("cross-worker controls", format!("{closed:?}"));
    }

    observer.close_now().await.er("observer cleanup")?;

    Ok(())
}

#[derive(Er)]
pub struct DroppedStartupErr {
    pub msg: &'static str,
}
async fn dropped_startup(program: &str) -> ErResult<(), DroppedStartupErr> {
    let (done, closed) = oneshot::channel();
    set_program(program);
    let started = begin(start_actor(
        setup("cancelled bootstrap", open, close),
        move |closed| done.send(closed).unwrap(),
    ));
    restore_program();
    TimeoutFuture::new(10).await;
    drop(started);

    let closed = closed.await.er("cancelled bootstrap never closed")?;
    closed.er("cancelled bootstrap")?;

    for block_start in [false, true] {
        let before = CLEANED.load(Ordering::SeqCst);
        let entered = Arc::new(AtomicBool::new(false));
        let starting = entered.clone();
        let (release, released) = oneshot::channel::<()>();
        let (done, closed) = oneshot::channel();
        let dropped = AktorNew {
            name: "dropped startup".into(),
            kind: AktorKind::BrowserThread,
            start: AktorStart::Try(async move || {
                starting.store(true, Ordering::Release);
                if block_start {
                    released.await.unwrap();
                }
                open().await
            }),
            end: close,
        };
        let started = begin(start_actor(dropped, move |closed| {
            done.send(closed).unwrap()
        }));

        let deadline = clock() + 5000.0;
        while !entered.load(Ordering::Acquire) && clock() < deadline {
            TimeoutFuture::new(1).await;
        }

        drop(started);

        if !entered.load(Ordering::Acquire) {
            er_bail!("shared initializer did not enter");
        }

        closed.await.er("close callback")?.er("dropped startup")?;
        assert!(release.is_closed());
        assert_eq!(
            CLEANED.load(Ordering::SeqCst),
            before + usize::from(!block_start)
        );
    }

    Ok(())
}
