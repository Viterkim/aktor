use crate::browser::{THREAD, echo_port, empty_app, round_trip, thread_async};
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
    pub fn catch_errors();
    #[wasm_bindgen(js_name = caughtErrors)]
    pub fn caught_errors() -> Vec<String>;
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

    runs_by_itself(&app).await?;
    opens_again_after_a_crash(&app, "broken zip", async |it| broken_zip(it).await).await?;
    opens_again_after_a_crash(&app, "js broke", async |it| broken_js(it).await).await?;
    closes_during_a_call(&app).await?;
    jobs(&app).await?;
    starts_with_a_port(&app).await?;
    one_ticket_for_three(&app).await?;
    outlives_its_starter(&app, false).await?;
    outlives_its_starter(&app, true).await?;
    ticket_of_a_dead_thread(&app).await?;
    when_the_starter_crashes(&app).await?;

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
    );
    aktor_spawn(pending::<()>(), AktorAtStop::CanBeCut);
}

async fn fall_over() {
    panic!("broken job");
}

#[aktor]
async fn broken_job(_: &Archive) {
    aktor_spawn(fall_over(), AktorAtStop::CanBeCut);
}

type Opened = AktorRunnerOf<Archive>;

async fn open(
    app: &AktorMain,
    saved_at_end: Arc<AtomicUsize>,
) -> ErResult<(Opened, oneshot::Receiver<AktorClosed>), RunnersErr> {
    let (tell, closed) = oneshot::channel();
    let archive = AktorNew {
        name: "archive".into(),
        kind: THREAD,
        start: AktorStart::Ready(async || Archive::default()),
        end: move |archive: Archive| {
            saved_at_end.store(archive.saved.load(Ordering::SeqCst), Ordering::SeqCst);
        },
    };

    let runner = aktor_runner(
        app,
        AktorRunnerSetup {
            start: async |runner| runner.start(archive, ()).await,
            grace: AktorGrace::Own(Duration::from_secs(5)),
            on_close: AktorOnClose::Tell(Box::new(move |closed| drop(tell.send(closed)))),
        },
    )
    .await
    .er("open the archive")?;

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

async fn runs_by_itself(app: &AktorMain) -> ErResult<(), RunnersErr> {
    let (third, ran) = oneshot::channel();
    let actor = AktorNew {
        name: "turns".into(),
        kind: THREAD,
        start: AktorStart::Ready(async move || (0, Some(third))),
        end: (),
    }
    .hooks(AktorHooks {
        turn: Some(three_turns),
        ..AktorHooks::NONE
    });
    let runner = aktor_runner(
        app,
        AktorRunnerSetup {
            start: async |runner| runner.start(actor, ()).await,
            grace: AktorGrace::LikeApp,
            on_close: AktorOnClose::ToApp,
        },
    )
    .await
    .er("start it")?;

    let ran = pin!(ran);
    let late = pin!(aktor_browser_sleep(Duration::from_secs(5)));
    if let Either::Right(_) = select(ran, late).await {
        er_bail!("the turn never came");
    }

    runner.close_now().await.er("close it")?;
    Ok(())
}

async fn opens_again_after_a_crash(
    app: &AktorMain,
    says: &str,
    crash: impl AsyncFnOnce(&Opened) -> Result<(), AktorRunnerEnded>,
) -> ErResult<(), RunnersErr> {
    let saved_at_end = Arc::new(AtomicUsize::new(usize::MAX));
    let (archive, report) = open(app, saved_at_end.clone()).await?;
    if crash(&archive).await != Err(AktorRunnerEnded) {
        er_bail!("a crashed runner answered");
    }

    let Err((_, report)) = report.await.er("the crash had no report")? else {
        er_bail!("a crashed runner closed fine");
    };
    if !report.contains(says) {
        er_bail!("the report lost the panic", report);
    }

    let end_ran = saved_at_end.load(Ordering::SeqCst) == 0;
    if end_ran != cfg!(panic = "unwind") {
        er_bail!("only a panic that unwinds gets to `end`", report);
    }

    let (archive, _) = open(app, Arc::default()).await?;
    let count = import(&archive, vec![1]).await.er("import after a crash")?;
    if count != 1 {
        er_bail!("the new archive has the old one's files");
    }

    archive.close_now().await.er("close it")?;
    Ok(())
}

async fn hangs_in_a_call(
    app: &AktorMain,
) -> ErResult<
    (
        Opened,
        impl Future<Output = Result<(), AktorRunnerEnded>>,
        Arc<AtomicUsize>,
    ),
    RunnersErr,
> {
    let saved_at_end = Arc::new(AtomicUsize::new(usize::MAX));
    let (archive, _) = open(app, saved_at_end.clone()).await?;

    let (entered, reading) = oneshot::channel();
    let read = read_forever(&archive, entered).push();
    reading.await.er("the read never ran")?;

    Ok((archive, read, saved_at_end))
}

async fn closes_during_a_call(app: &AktorMain) -> ErResult<(), RunnersErr> {
    let (archive, read, saved_at_end) = hangs_in_a_call(app).await?;
    let closed = archive.close_now().await;
    if read.await != Err(AktorRunnerEnded) || closed.is_ok() {
        er_bail!("a cut call wasn't told", format!("{closed:?}"));
    }
    if saved_at_end.load(Ordering::SeqCst) != 0 {
        er_bail!("`end` didn't run after the cut call");
    }

    let around = empty_app();
    let (_archive, read, saved_at_end) = hangs_in_a_call(&around).await?;
    drop(around.close_now().await);
    if read.await != Err(AktorRunnerEnded) || saved_at_end.load(Ordering::SeqCst) != 0 {
        er_bail!("`end` didn't run when the app closed over a hanging call");
    }

    Ok(())
}

async fn jobs(app: &AktorMain) -> ErResult<(), RunnersErr> {
    let saved_at_end = Arc::new(AtomicUsize::new(0));
    let (archive, _) = open(app, saved_at_end.clone()).await?;
    save_later(&archive).await.er("spawn both jobs")?;

    let answer = archive.spawn(async { AktorDone(85) }, AktorAtStop::MustFinish);
    if answer.await.er("job from the page")? != 85 {
        er_bail!("wrong job result");
    }

    archive.close_now().await.er("close it")?;
    if saved_at_end.load(Ordering::SeqCst) != 1 {
        er_bail!("`end` ran before the save was done");
    }

    let (archive, report) = open(app, Arc::default()).await?;
    broken_job(&archive).await.er("spawn a broken job")?;

    let Err((_, report)) = report.await.er("no report")? else {
        er_bail!("a runner with a broken job closed fine");
    };
    if !report.contains("broken job") {
        er_bail!("the report lost a job's panic", report);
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

async fn one_ticket_for_three(app: &AktorMain) -> ErResult<(), RunnersErr> {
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
    let taker = aktor_thread_async(
        app,
        thread_async("taker", AktorAtStop::CanBeCut),
        body,
        |went| went,
    );
    match taker.result().await {
        AktorWent::Done((false, answers)) if answers == [Some(85.0); 2] => {}
        other => er_bail!("three things didn't come over", format!("{other:?}")),
    }

    let port = echo_port();
    let refused = aktor_ticket((port.clone(), js_sys::Date::new_0())).err();
    if refused.is_none_or(|(error, _)| error != AktorTicketError::NotTransferable) {
        er_bail!("a date went over");
    }
    let answer = JsFuture::from(round_trip(&port)).await;
    if answer.er_val(|_| "the port died with the date")?.as_f64() != Some(85.0) {
        er_bail!("the port went without the date");
    }

    let port = echo_port();
    let watched = watched_stream();
    let locked = watched.get(0).unchecked_into::<web_sys::ReadableStream>();
    let _reader = locked.get_reader();
    if aktor_ticket((port.clone(), locked)).is_ok() {
        er_bail!("a stream somebody reads went over");
    }
    let answer = JsFuture::from(round_trip(&port)).await;
    if answer.er_val(|_| "the port died with the stream")?.as_f64() != Some(85.0) {
        er_bail!("the port went without the stream");
    }

    let wrong = aktor_ticket((echo_port(), echo_port().unchecked_into::<js_sys::Date>()));
    let wrong = wrong.er("ticket for the wrong pair")?;
    match wrong.take().await {
        Err((AktorTicketError::WrongType, _)) => Ok(()),
        Err((_, report)) => er_bail!("another error for the wrong pair", report),
        Ok(_) => er_bail!("took a port for a date in a pair"),
    }
}

async fn starts_with_a_port(app: &AktorMain) -> ErResult<(), RunnersErr> {
    let ticket = aktor_ticket(echo_port()).er("ticket for the first port")?;
    let socket = AktorNew {
        name: "socket".into(),
        kind: THREAD,
        start: AktorStart::Try(async || ticket.take().await.map(Socket)),
        end: (),
    };
    let socket = aktor_runner(
        app,
        AktorRunnerSetup {
            start: async |runner| runner.start(socket, ()).await,
            grace: AktorGrace::Own(Duration::from_secs(5)),
            on_close: AktorOnClose::ToApp,
        },
    )
    .await
    .er("open the socket")?;

    if ask(&socket).await != Ok(Some(85.0)) {
        er_bail!("the actor didn't get its port");
    }

    let ticket = aktor_ticket(echo_port()).er("ticket for a port")?;
    let changed = change_port(&socket, ticket).await.er("socket ended")?;
    changed.er("take the port")?;
    if ask(&socket).await != Ok(Some(85.0)) {
        er_bail!("the port from the ticket doesn't answer");
    }

    let port = echo_port().unchecked_into::<js_sys::Date>();
    let ticket = aktor_ticket(port).er("ticket for the wrong type")?;
    if take_date(&socket, ticket).await != Ok(Some(AktorTicketError::WrongType)) {
        er_bail!("took a port for a date");
    }

    socket.close_now().await.er("close it")?;
    Ok(())
}

struct Starter;

#[aktor]
async fn open_from_here(
    _: &Starter,
    app: AktorMain,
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

async fn starter(app: &AktorMain) -> ErResult<AktorRunnerOf<Starter>, RunnersErr> {
    let starter = AktorNew {
        name: "starter".into(),
        kind: THREAD,
        start: AktorStart::Ready(async || Starter),
        end: (),
    };

    aktor_runner(
        app,
        AktorRunnerSetup {
            start: async |runner| runner.start(starter, ()).await,
            grace: AktorGrace::Own(Duration::from_secs(5)),
            on_close: AktorOnClose::ToApp,
        },
    )
    .await
    .er("start the starter")
}

async fn ticket_of_a_dead_thread(app: &AktorMain) -> ErResult<(), RunnersErr> {
    let starter = starter(app).await?;
    let watched = watched_stream();
    let ticket = aktor_ticket(watched.get(0).unchecked_into::<js_sys::Object>())
        .er("ticket for a stream")?;
    let stopped = JsFuture::from(watched.get(1).unchecked_into::<js_sys::Promise>());

    if trap_with(&starter, ticket).await != Err(AktorRunnerEnded) {
        er_bail!("a trapped thread answered");
    }

    let late = aktor_browser_sleep(Duration::from_secs(30));
    match select(pin!(stopped), pin!(late)).await {
        Either::Left((Ok(_), _)) => Ok(()),
        Either::Left((Err(_), _)) | Either::Right(_) => {
            er_bail!("the page kept the stream of a dead thread")
        }
    }
}

type Kept = (oneshot::Receiver<()>, oneshot::Sender<u32>);
type Entered = tokio::sync::mpsc::UnboundedSender<()>;

#[aktor]
async fn start_threads(
    _: &Starter,
    app: AktorMain,
    (release, sent): Kept,
    entered: Entered,
) -> [AktorWorkHandle<AktorWent<u32>>; 2] {
    let kept = AktorThreadAsyncSetup {
        life: AktorLife::UntilDone,
        ..thread_async("kept", AktorAtStop::CanBeCut)
    };
    let answers = async move |_| {
        if release.await.is_ok() {
            let _ = sent.send(85);
        }
    };
    drop(aktor_thread_async(&app, kept, answers, |_| {}));

    [AktorAtStop::CanBeCut, AktorAtStop::MustFinish].map(|at_stop| {
        let entered = entered.clone();
        aktor_thread_async(
            &app,
            thread_async("moved", at_stop),
            async move |stop: AktorStopping| {
                let _ = entered.send(());
                match at_stop {
                    AktorAtStop::CanBeCut | AktorAtStop::CantStop => pending().await,
                    AktorAtStop::MustFinish => stop.stopped().await,
                }
                let _ = aktor_browser_sleep(Duration::from_millis(20)).await;
                AktorDone(17)
            },
            |went| went,
        )
    })
}

async fn when_the_starter_crashes(app: &AktorMain) -> ErResult<(), RunnersErr> {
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

    match dropped.result().await {
        AktorWent::Crashed(report)
            if report.contains("the browser thread that started it crashed")
                && report.contains("unreachable") => {}
        other => er_bail!("nobody stopped that thread", format!("{other:?}")),
    }
    match finishes.result().await {
        AktorWent::Done(17) => {}
        other => er_bail!("it didn't get to finish", format!("{other:?}")),
    }

    release.send(()).er_val(|()| "the kept one went too")?;
    match sent.await {
        Ok(85) => Ok(()),
        other => er_bail!("the kept one stopped", format!("{other:?}")),
    }
}

async fn outlives_its_starter(app: &AktorMain, closing: bool) -> ErResult<(), RunnersErr> {
    let starter = starter(app).await?;
    let saved_at_end = Arc::new(AtomicUsize::new(0));

    let archive = open_from_here(&starter, app.clone(), saved_at_end.clone())
        .await
        .er("the starter ended")??;
    save_later(&archive).await.er("save from the page")?;

    if closing {
        drop(archive.close_now());
    }
    catch_errors();
    drop(trap(&starter).push());

    let report = format!("{:?}", archive.closed().await);
    let printed = caught_errors();
    let on_close_lost =
        |line: &String| line.starts_with("Aktor: the browser thread with this `on_close` trapped");
    if printed.len() != 1 || !printed.iter().all(on_close_lost) {
        er_bail!("the lost `on_close` has to be on the console", printed);
    }
    if !report.contains("OpeningThreadCrashed")
        || report.contains("left running")
        || saved_at_end.load(Ordering::SeqCst) != 1
    {
        er_bail!("the page didn't close it", report);
    }

    Ok(())
}
