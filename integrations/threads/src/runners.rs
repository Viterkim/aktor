use crate::browser::{echo_port, empty_app, round_trip, thread_task};
use aktor::*;
use core::{
    future::pending,
    pin::pin,
    sync::atomic::{AtomicUsize, Ordering},
    time::Duration,
};
use er::*;
use futures_util::future::{Either, select};
use std::{panic::AssertUnwindSafe, sync::Arc};
use tokio::sync::oneshot;
use wasm_bindgen::prelude::*;
use wasm_bindgen_futures::JsFuture;

#[wasm_bindgen(inline_js = r#"
export function watchedStream() {
    let stream;
    const stopped = new Promise(cancel => { stream = new ReadableStream({ cancel }); });

    return [stream, stopped];
}

export function throwInJs() {
    throw new Error('js broke');
}

const { error } = console;
const errors = [];

export function catchErrors() {
    console.error = message => { errors.push(message); };
}

export function caughtErrors() {
    console.error = error;
    return errors.splice(0);
}
"#)]
extern "C" {
    #[wasm_bindgen(js_name = watchedStream)]
    fn watched_stream() -> js_sys::Array;
    #[wasm_bindgen(js_name = throwInJs)]
    fn throw_in_js();
    #[wasm_bindgen(js_name = catchErrors)]
    pub fn capture_console_errors();
    #[wasm_bindgen(js_name = caughtErrors)]
    pub fn take_console_errors() -> Vec<String>;
}

#[wasm_bindgen]
pub async fn runners() -> Result<(), JsValue> {
    Ok(AssertUnwindSafe(all_runners()).await.er_report()?)
}

#[derive(Er)]
struct RunnersErr {
    msg: &'static str,
}
async fn all_runners() -> ErResult<(), RunnersErr> {
    let app = empty_app();

    scheduled_turns(&app).await?;
    restart_after_crash(&app, "broken zip", async |it| broken_zip(it).await).await?;
    restart_after_crash(&app, "js broke", async |it| broken_js(it).await).await?;
    close_during_call().await?;
    jobs(&app).await?;
    port_tickets(&app).await?;
    tuple_tickets(&app).await?;
    runner_on_starter_crash(&app, false).await?;
    runner_on_starter_crash(&app, true).await?;
    release_ticket_on_crash(&app).await?;
    threads_on_starter_crash(&app).await?;
    traps_in_start(&app).await?;
    app_on_owner_crash(&app).await?;
    page_actor_from_worker(&app).await?;

    app.close_now().await.er("close app")?;
    Ok(())
}

#[derive(Default)]
struct Archive {
    files: Vec<Vec<u8>>,
    saved: Arc<AtomicUsize>,
}

#[aktor]
fn import(archive: &mut Archive, file: Vec<u8>) -> usize {
    archive.files.push(file);
    archive.files.len()
}

#[aktor]
async fn broken_zip(_: &Archive) {
    panic!("broken zip");
}

#[aktor]
async fn broken_js(_: &Archive) {
    throw_in_js();
}

#[aktor]
async fn read_forever(_: &Archive, entered: oneshot::Sender<()>) {
    let _ = entered.send(());
    pending().await
}

#[aktor]
async fn save_later(archive: &Archive) {
    let saved = archive.saved.clone();

    aktor_spawn_local(
        async move {
            if aktor_browser_sleep(Duration::from_secs(1)).await {
                saved.fetch_add(1, Ordering::SeqCst);
            }
        },
        AktorAtStop::MustFinish,
        AktorIfItEnds::OwnerGoesOn,
    );
    aktor_spawn(
        pending::<()>(),
        AktorAtStop::CanBeCut,
        AktorIfItEnds::OwnerGoesOn,
    );
}

#[aktor]
async fn broken_job(_: &Archive) {
    aktor_spawn::<(), _>(
        async { panic!("broken job") },
        AktorAtStop::CanBeCut,
        AktorIfItEnds::OwnerGoesOn,
    );
}

type Opened = AktorRunnerOf<Archive>;

fn new_runner(app: &AktorApp) -> AktorRunner {
    aktor_runner(AktorRunnerSetup::InApp {
        app,
        on_close: AktorOnClose::Return,
    })
}

async fn open(
    app: &AktorApp,
    saved_at_end: Arc<AtomicUsize>,
) -> ErResult<(Opened, oneshot::Receiver<AktorClosed>), RunnersErr> {
    let (notify, closed) = oneshot::channel();
    let archive = AktorNew {
        name: "archive".into(),
        kind: AktorKind::BrowserThread,
        start: AktorStart::Ready(async || Archive::default()),
        end: move |archive: Archive| {
            saved_at_end.store(archive.saved.load(Ordering::SeqCst), Ordering::SeqCst);
        },
    };

    let runner = aktor_runner(AktorRunnerSetup::InApp {
        app,
        on_close: AktorOnClose::Tell(Box::new(move |closed| drop(notify.send(closed)))),
    });
    let runner = aktor_start(runner, archive).await.er("open the archive")?;

    Ok((runner, closed))
}

fn three_turns(turns: &mut (u32, Option<oneshot::Sender<()>>)) -> AktorNext {
    turns.0 += 1;

    match turns.0 {
        1 => AktorNext::At(AktorInstant::now() + Duration::from_millis(5)),
        2 => AktorNext::Now,
        _ => {
            drop(turns.1.take());
            AktorNext::AfterCall
        }
    }
}

async fn scheduled_turns(app: &AktorApp) -> ErResult<(), RunnersErr> {
    let (third, ran) = oneshot::channel();
    let actor = AktorNew {
        name: "turns".into(),
        kind: AktorKind::BrowserThread,
        start: AktorStart::Ready(async move || (0, Some(third))),
        end: (),
    }
    .hooks(AktorHooks {
        turn: Some(three_turns),
        ..AktorHooks::NONE
    });
    let runner = aktor_start(new_runner(app), actor)
        .await
        .er("start runner")?;

    let ran = pin!(ran);
    let timeout = pin!(aktor_browser_sleep(Duration::from_secs(5)));
    if let Either::Right(_) = select(ran, timeout).await {
        er_bail!("turn hook did not run three times within 5 seconds");
    }

    runner.close_now().await.er("close runner")?;
    Ok(())
}

async fn restart_after_crash(
    app: &AktorApp,
    expected: &str,
    crash: impl AsyncFnOnce(&Opened) -> Result<(), AktorRunnerEnded>,
) -> ErResult<(), RunnersErr> {
    let saved_at_end = Arc::new(AtomicUsize::new(usize::MAX));
    let (archive, report) = open(app, saved_at_end.clone()).await?;
    if crash(&archive).await != Err(AktorRunnerEnded) {
        er_bail!("expected AktorRunnerEnded after the crash");
    }

    let Err((_, report)) = report.await.er("the crash had no report")? else {
        er_bail!("runner reported success after a crash");
    };
    if !report.contains(expected) {
        er_bail!("runner report omitted the crash reason", report);
    }

    let end_ran = saved_at_end.load(Ordering::SeqCst) == 0;
    if end_ran != cfg!(panic = "unwind") {
        er_bail!(
            "expected `end` after a crash only with panic=unwind",
            report
        );
    }

    let (archive, _) = open(app, Arc::default()).await?;
    let count = import(&archive, vec![1]).await.er("import after a crash")?;
    if count != 1 {
        er_bail!("expected one file in the reopened archive");
    }

    archive.close_now().await.er("close runner")?;
    Ok(())
}

async fn close_during_call() -> ErResult<(), RunnersErr> {
    for close_app in [false, true] {
        let app = empty_app();
        let saved_at_end = Arc::new(AtomicUsize::new(usize::MAX));
        let (archive, _) = open(&app, saved_at_end.clone()).await?;

        let (entered, reading) = oneshot::channel();
        let read = read_forever(&archive, entered).push();
        reading.await.er("the read never ran")?;

        let (closed, call_error, end_error) = if close_app {
            (
                app.close_now().await,
                "expected app shutdown to fail and the interrupted call to return AktorRunnerEnded",
                "`end` ran during app shutdown despite a blocked call",
            )
        } else {
            (
                archive.close_now().await,
                "expected failed runner shutdown and AktorRunnerEnded for the interrupted call",
                "`end` ran after runner shutdown interrupted the call",
            )
        };

        if read.await != Err(AktorRunnerEnded) || closed.is_ok() {
            er_bail!(call_error, format!("{closed:?}"));
        }
        if saved_at_end.load(Ordering::SeqCst) != usize::MAX {
            er_bail!(end_error);
        }
        if !close_app {
            drop(app.close_now().await);
        }
    }

    Ok(())
}

async fn jobs(app: &AktorApp) -> ErResult<(), RunnersErr> {
    let saved_at_end = Arc::new(AtomicUsize::new(0));
    let (archive, _) = open(app, saved_at_end.clone()).await?;
    save_later(&archive).await.er("spawn both jobs")?;

    let answer = archive.spawn(async { AktorDone(85) }, AktorAtStop::MustFinish);
    if answer.await.er("job from the page")? != 85 {
        er_bail!("wrong job result");
    }

    archive.close_now().await.er("close runner")?;
    if saved_at_end.load(Ordering::SeqCst) != 1 {
        er_bail!("`end` ran before the save was done");
    }

    let (archive, report) = open(app, Arc::default()).await?;
    broken_job(&archive).await.er("spawn a broken job")?;

    if cfg!(panic = "unwind") {
        archive
            .spawn(async {}, AktorAtStop::MustFinish)
            .await
            .er("actor stopped accepting jobs after a job panicked")?;
        archive.close_now().await.er("close runner")?;
        return Ok(());
    }

    let Err((_, report)) = report.await.er("no report")? else {
        er_bail!("runner reported success after a job aborted the worker");
    };
    if !report.contains("broken job") {
        er_bail!("runner report omitted the job panic", report);
    }

    Ok(())
}

struct Socket(web_sys::MessagePort);

#[aktor]
async fn ask(socket: &Socket) -> Option<f64> {
    let answer = JsFuture::from(round_trip(&socket.0)).await.ok()?;
    answer.as_f64()
}

#[aktor]
async fn change_port(
    socket: &mut Socket,
    port: AktorTicket<web_sys::MessagePort>,
) -> Result<(), (AktorTicketError, String)> {
    socket.0 = port.take().await?;
    Ok(())
}

#[aktor]
async fn take_date(_: &Socket, date: AktorTicket<js_sys::Date>) -> Option<AktorTicketError> {
    let (error, _) = date.take().await.err()?;
    Some(error)
}

async fn tuple_tickets(app: &AktorApp) -> ErResult<(), RunnersErr> {
    let watched = watched_stream();
    let stream = watched.get(0).unchecked_into::<web_sys::ReadableStream>();
    let ticket = aktor_ticket((echo_port(), stream, echo_port())).er("ticket for three")?;

    let body = async move |_| -> Result<_, (AktorTicketError, String)> {
        let (port, stream, other) = ticket.take().await?;
        let locked = stream.locked();

        let mut answers = Vec::new();
        for port in [port, other] {
            let answer = JsFuture::from(round_trip(&port)).await;
            answers.push(answer.ok().and_then(|answer| answer.as_f64()));
        }
        Ok((locked, answers))
    };
    let taker = aktor_task(
        app,
        thread_task("taker", AktorAtStop::CanBeCut),
        body,
        AktorReturn,
    );
    match taker.answer.await {
        Ok((false, answers)) if answers == [Some(85.0); 2] => {}
        other => er_bail!(
            "expected unlocked stream and two replies of 85",
            format!("{other:?}")
        ),
    }

    let port = echo_port();
    let refused = aktor_ticket((port.clone(), js_sys::Date::new_0())).err();
    if refused.is_none_or(|(error, _)| error != AktorTicketError::NotTransferable) {
        er_bail!("expected NotTransferable for a Date");
    }
    let answer = JsFuture::from(round_trip(&port)).await;
    if answer
        .er_val(|_| "port failed after Date rejection")?
        .as_f64()
        != Some(85.0)
    {
        er_bail!("wrong port reply after the browser rejected the Date");
    }

    let port = echo_port();
    let watched = watched_stream();
    let locked = watched.get(0).unchecked_into::<web_sys::ReadableStream>();
    let _reader = locked.get_reader();
    if aktor_ticket((port.clone(), locked)).is_ok() {
        er_bail!("aktor_ticket accepted a locked stream");
    }
    let answer = JsFuture::from(round_trip(&port)).await;
    if answer
        .er_val(|_| "port failed after stream rejection")?
        .as_f64()
        != Some(85.0)
    {
        er_bail!("wrong port reply after aktor_ticket rejected the locked stream");
    }

    let wrong = aktor_ticket((echo_port(), echo_port().unchecked_into::<js_sys::Date>()));
    let wrong = wrong.er("ticket for the wrong pair")?;
    match wrong.take().await {
        Err((AktorTicketError::WrongType, _)) => Ok(()),
        Err((_, report)) => er_bail!("expected WrongType for the second tuple item", report),
        Ok(_) => er_bail!("ticket accepted a MessagePort as the tuple's Date"),
    }
}

async fn port_tickets(app: &AktorApp) -> ErResult<(), RunnersErr> {
    let ticket = aktor_ticket(echo_port()).er("ticket for the first port")?;
    let socket = AktorNew {
        name: "socket".into(),
        kind: AktorKind::BrowserThread,
        start: AktorStart::Try(async || ticket.take().await.map(Socket)),
        end: (),
    };
    let socket = aktor_start(new_runner(app), socket)
        .await
        .er("open the socket")?;

    if ask(&socket).await != Ok(Some(85.0)) {
        er_bail!("wrong or missing reply from the actor's initial port");
    }

    let ticket = aktor_ticket(echo_port()).er("ticket for a port")?;
    let changed = change_port(&socket, ticket).await.er("socket ended")?;
    changed.er("take the port")?;
    if ask(&socket).await != Ok(Some(85.0)) {
        er_bail!("wrong or missing reply from the replacement port");
    }

    let port = echo_port().unchecked_into::<js_sys::Date>();
    let ticket = aktor_ticket(port).er("ticket for the wrong type")?;
    if take_date(&socket, ticket).await != Ok(Some(AktorTicketError::WrongType)) {
        er_bail!("expected WrongType for a MessagePort cast to a Date");
    }

    socket.close_now().await.er("close runner")?;
    Ok(())
}

struct Starter;

#[aktor]
async fn open_from_here(
    _: &Starter,
    app: AktorApp,
    saved_at_end: Arc<AtomicUsize>,
) -> ErResult<Opened, RunnersErr> {
    let (archive, _) = open(&app, saved_at_end).await?;
    Ok(archive)
}

#[aktor]
async fn trap(_: &Starter) {
    core::arch::wasm32::unreachable()
}

#[aktor]
async fn trap_with(_: &Starter, stream: AktorTicket<js_sys::Object>) {
    let _stream = stream;
    core::arch::wasm32::unreachable()
}

async fn starter(app: &AktorApp) -> ErResult<AktorRunnerOf<Starter>, RunnersErr> {
    let starter = AktorNew {
        name: "starter".into(),
        kind: AktorKind::BrowserThread,
        start: AktorStart::Ready(async || Starter),
        end: (),
    };

    let runner = aktor_runner(AktorRunnerSetup::InApp {
        app,
        on_close: AktorOnClose::ToApp,
    });
    aktor_start(runner, starter).await.er("start the starter")
}

async fn release_ticket_on_crash(app: &AktorApp) -> ErResult<(), RunnersErr> {
    let starter = starter(app).await?;
    let watched = watched_stream();
    let ticket = aktor_ticket(watched.get(0).unchecked_into::<js_sys::Object>())
        .er("ticket for a stream")?;
    let stopped = JsFuture::from(watched.get(1).unchecked_into::<js_sys::Promise>());

    if trap_with(&starter, ticket).await != Err(AktorRunnerEnded) {
        er_bail!("expected AktorRunnerEnded after the worker trapped");
    }

    let timeout = aktor_browser_sleep(Duration::from_secs(30));
    match select(pin!(stopped), pin!(timeout)).await {
        Either::Left((Ok(_), _)) => Ok(()),
        Either::Left((Err(_), _)) | Either::Right(_) => {
            er_bail!("stream cancellation failed or timed out after the worker crashed")
        }
    }
}

type Kept = (oneshot::Receiver<()>, oneshot::Sender<u32>);
type Entered = tokio::sync::mpsc::UnboundedSender<()>;

#[aktor]
async fn start_threads(
    _: &Starter,
    app: AktorApp,
    (release, sent): Kept,
    entered: Entered,
) -> [AktorWork<u32>; 2] {
    let kept = AktorTaskSetup {
        stops: AktorStops::OnlyWithOwner,
        ..thread_task("kept", AktorAtStop::CanBeCut)
    };
    let answers = async move |_| {
        if release.await.is_ok() {
            let _ = sent.send(85);
        }
    };
    drop(aktor_task(&app, kept, answers, |_| {}));

    [AktorAtStop::CanBeCut, AktorAtStop::MustFinish].map(|at_stop| {
        let entered = entered.clone();
        aktor_task(
            &app,
            thread_task("moved", at_stop),
            async move |stop: AktorStopping| {
                let _ = entered.send(());
                match at_stop {
                    AktorAtStop::CanBeCut | AktorAtStop::MustStart | AktorAtStop::CantStop => {
                        pending().await
                    }
                    AktorAtStop::MustFinish => stop.stopped().await,
                }
                let _ = aktor_browser_sleep(Duration::from_millis(20)).await;
                AktorDone(17)
            },
            AktorReturn,
        )
    })
}

async fn threads_on_starter_crash(app: &AktorApp) -> ErResult<(), RunnersErr> {
    let starter = starter(app).await?;
    let (release, released) = oneshot::channel();
    let (send, sent) = oneshot::channel();
    let (entered, mut running) = tokio::sync::mpsc::unbounded_channel();
    let [dropped, finishes] = start_threads(&starter, app.clone(), (released, send), entered)
        .await
        .er("the starter ended")?;

    for _ in 0..2 {
        running.recv().await.er("a body never ran")?;
    }
    drop(trap(&starter).push());

    match dropped.answer.await {
        Err((AktorWentError::Crashed, report))
            if report.contains("the browser thread that launched this work crashed")
                && report.contains("unreachable") => {}
        other => er_bail!(
            "CanBeCut thread did not report the starter crash",
            format!("{other:?}")
        ),
    }
    match finishes.answer.await {
        Ok(17) => {}
        other => er_bail!(
            "expected 17 from the MustFinish thread",
            format!("{other:?}")
        ),
    }

    release
        .send(())
        .er_val(|()| "OnlyWithOwner thread stopped before release")?;
    match sent.await {
        Ok(85) => Ok(()),
        other => er_bail!(
            "expected 85 from the OnlyWithOwner thread",
            format!("{other:?}")
        ),
    }
}

async fn runner_on_starter_crash(app: &AktorApp, closing: bool) -> ErResult<(), RunnersErr> {
    let starter = starter(app).await?;
    let saved_at_end = Arc::new(AtomicUsize::new(0));

    let archive = open_from_here(&starter, app.clone(), saved_at_end.clone())
        .await
        .er("the starter ended")??;
    save_later(&archive).await.er("save from the page")?;

    if closing {
        drop(archive.close_now());
    }
    capture_console_errors();
    drop(trap(&starter).push());

    let report = format!("{:?}", archive.closed().await);
    let printed = take_console_errors();
    let prefix = "Aktor: the browser thread with this `on_close` trapped";
    if !matches!(printed.as_slice(), [line] if line.starts_with(prefix)) {
        er_bail!(
            "expected one console error for the skipped `on_close`",
            printed
        );
    }
    if !report.contains("OpeningThreadCrashed")
        || report.contains("left running")
        || saved_at_end.load(Ordering::SeqCst) != 1
    {
        er_bail!(
            "expected archive cleanup and a starter crash report",
            report
        );
    }

    Ok(())
}

async fn traps_in_start(app: &AktorApp) -> ErResult<(), RunnersErr> {
    let actor = AktorNew {
        name: "traps".into(),
        kind: AktorKind::BrowserThread,
        start: AktorStart::Ready(async || -> Starter { core::arch::wasm32::unreachable() }),
        end: (),
    };
    let starting = aktor_start(new_runner(app), actor);

    match aktor_wait_for(Duration::from_secs(3), starting).await {
        AktorWaited::Ready(Err(_)) => Ok(()),
        AktorWaited::Ready(Ok(_)) => er_bail!("started an actor that trapped"),
        AktorWaited::TimedOut | AktorWaited::Stopped => er_bail!("unfinished startup after trap"),
    }
}

async fn app_on_owner_crash(app: &AktorApp) -> ErResult<(), RunnersErr> {
    let (send, opened) = oneshot::channel();
    let body = async move |_| {
        let inner = aktor_app(AktorAppSetup {
            on_failure: Box::new(|_| {}),
            on_close: Box::new(|_| {}),
            grace: AktorLimit::Wait,
            process: AktorProcess::KeepRunning,
        });
        let fails = async |stop: AktorStopping| {
            stop.stopped().await;
            Err::<(), _>(std::io::Error::other("chat broke"))
        };
        let chat = thread_task("chat", AktorAtStop::MustStart);
        let chat = aktor_task(&inner, chat, fails, AktorToApp);
        let _ = send.send((inner, chat));

        let _ = aktor_browser_sleep(Duration::from_millis(100)).await;
        core::arch::wasm32::unreachable()
    };
    capture_console_errors();
    let owner = thread_task("app owner", AktorAtStop::CanBeCut);
    let _owner = aktor_task(app, owner, body, |_: AktorWent| {});

    let (inner, _chat) = opened.await.er("the app never opened")?;
    let closed = aktor_wait_for(Duration::from_secs(3), inner.closed()).await;
    drop(take_console_errors());
    match closed {
        AktorWaited::Ready(Err(_)) => Ok(()),
        AktorWaited::Ready(Ok(())) => er_bail!("app reported success after owner crash"),
        AktorWaited::TimedOut | AktorWaited::Stopped => {
            er_bail!("app still open after owner crash")
        }
    }
}

async fn page_actor_from_worker(app: &AktorApp) -> ErResult<(), RunnersErr> {
    let inside = app.clone();
    let body = async move |_| {
        let actor = AktorNew {
            name: "page actor".into(),
            kind: AktorKind::BrowserLocal,
            start: AktorStart::Ready(async || Starter),
            end: (),
        };
        AktorDone(aktor_start(&inside, actor).await.err())
    };
    let setup = thread_task("starts a page actor", AktorAtStop::CanBeCut);
    let started = aktor_task(app, setup, body, AktorReturn).answer.await;

    if !matches!(started, Ok(Some((AktorStartError::NeverRan, _)))) {
        er_bail!(
            "expected NeverRan for a page actor on a worker",
            format!("{started:?}")
        );
    }

    let actor = AktorNew {
        name: "page actor".into(),
        kind: AktorKind::BrowserLocal,
        start: AktorStart::Ready(async || Starter),
        end: (),
    };
    aktor_start(app, actor)
        .await
        .er("start the actor on the page")?;
    Ok(())
}
