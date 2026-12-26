#![cfg(not(target_family = "wasm"))]

#[path = "support/process.rs"]
mod process;
#[path = "support/soon.rs"]
mod soon;

use aktor::*;
use er::*;
use soon::soon;
use std::{
    error::Error,
    future::pending,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    sync::oneshot,
    time::{sleep, timeout},
};

type Log = Arc<Mutex<Vec<&'static str>>>;

struct Part(&'static str);
type Plain = Aktor<Part>;

#[aktor]
async fn crash(part: &Part) -> usize {
    panic!("{} lost its disk", part.0);
}

#[aktor]
async fn length(part: &Part) -> usize {
    part.0.len()
}

#[aktor]
async fn hang(_: &Part) {
    pending().await
}

#[derive(Er)]
struct OpenErr;

#[derive(Er)]
struct BootErr(&'static str);

fn kind() -> AktorKind::TokioThread {
    AktorKind::TokioThread {
        stuck: AktorStuck::Cancel,
    }
}

fn thread(name: &str, at_stop: AktorAtStop) -> AktorThreadAsyncSetup {
    AktorThreadAsyncSetup {
        name: name.into(),
        kind: AktorThreadAsyncKind::Tokio,
        life: AktorLife::EndsOwner,
        at_stop,
    }
}

fn part(name: &'static str, log: &Log) -> impl AktorDefinition<Plain> + use<> {
    let log = log.clone();

    AktorNew {
        name: name.into(),
        kind: kind(),
        start: AktorStart::Ready(async move || Part(name)),
        end: move |_| log.lock().unwrap().push(name),
    }
}

fn slow(name: &'static str, log: &Log) -> impl AktorDefinition<Plain> + use<> {
    let log = log.clone();

    AktorNew {
        name: name.into(),
        kind: kind(),
        start: AktorStart::Ready(async move || {
            sleep(Duration::from_millis(100)).await;
            Part(name)
        }),
        end: move |_| log.lock().unwrap().push(name),
    }
}

fn broken(name: &'static str) -> impl AktorTryDefinition<Plain, OpenErr, Plain> {
    AktorNew {
        name: name.into(),
        kind: kind(),
        start: AktorStart::Try(async move |_: Plain| -> ErResult<Part, OpenErr> {
            er_bail!(OpenErr, "the folder is read only")
        }),
        end: (),
    }
}

fn never_up(name: &'static str) -> impl AktorDefinition<Plain, Plain> {
    AktorNew {
        name: name.into(),
        kind: kind(),
        start: AktorStart::Ready(async |_: Plain| pending::<Part>().await),
        end: (),
    }
}

fn runner<F, S>(start: F) -> AktorRunnerSetup<F, S>
where
    F: AsyncFnOnce(&AktorRunnerStarting) -> S,
{
    AktorRunnerSetup {
        start,
        on_close: AktorOnClose::ToApp,
        grace: AktorGrace::Own(Duration::from_secs(1)),
    }
}

fn main_app<F, S>(start: F) -> AktorMainSetup<F, S>
where
    F: AsyncFnOnce(&AktorMainStarting) -> S,
{
    AktorMainSetup {
        start,
        on_failure: Box::new(|(_, report)| eprintln!("{report}")),
        on_close: Box::new(|_| {}),
        grace: Duration::from_secs(1),
        process: AktorProcess::KeepRunning,
    }
}

async fn empty_app() -> AktorMain<()> {
    aktor_main(main_app(async |_| {})).await.unwrap()
}

fn ended(log: &Log) -> Vec<&'static str> {
    log.lock().unwrap().clone()
}

fn failed<T, E>(started: Result<T, (AktorStartError<E>, String)>) -> String {
    let Err((AktorStartError::Crashed, text)) = started else {
        panic!("expected AktorStartError::Crashed");
    };

    text
}

fn said<T, E>(started: Result<T, (AktorStartError<E>, String)>) -> (E, String) {
    let Err((AktorStartError::Failed(error), text)) = started else {
        panic!("expected the function's own error");
    };

    (error, text)
}

#[derive(Er)]
struct FlushErr;

#[tokio::test]
async fn failed_start_closes_the_rest() {
    let log = Log::default();
    let closing = log.clone();
    let history = AktorNew {
        name: "history".into(),
        kind: kind(),
        start: AktorStart::Ready(async || Part("history")),
        end: async move |_| {
            sleep(Duration::from_millis(50)).await;
            closing.lock().unwrap().push("history");
            ErResult::<(), FlushErr>::Err(er_new!(FlushErr))
        },
    };

    let started = aktor_runner(
        &empty_app().await,
        runner(async |server| -> ErResult<(), BootErr> {
            let history = server.start(history, ()).await;
            let files: Result<_, (OpenErr, String)> = server.start(broken("files"), &history).await;
            files.er("files")?;

            Ok(())
        }),
    )
    .await;

    let (BootErr(step), text) = said(started);
    assert_eq!(step, "files");
    assert!(
        text.contains("read only") && text.contains("FlushErr"),
        "{text}"
    );
    assert_eq!(ended(&log), ["history"]);
}

#[tokio::test]
async fn cut_while_closing_keeps_my_error() {
    let app = empty_app().await;

    for start_fails in [true, false] {
        let log = Log::default();
        let setup = runner(async |server| -> ErResult<(), BootErr> {
            let history = server.start(part("history", &log), ()).await;
            drop(hang(&history).push());

            if start_fails {
                server.start(broken("files"), &history).await.er("mine")?;
            }
            "nope".parse::<u16>().er("mine")?;

            Ok(())
        });
        let grace = Duration::from_millis(100);
        let started = aktor_runner(
            &app,
            AktorRunnerSetup {
                grace: AktorGrace::Own(grace),
                ..setup
            },
        )
        .await;

        assert_eq!(said(started).0.0, "mine");
    }
}

#[tokio::test]
async fn crash_drops_the_function() {
    let log = Log::default();
    let started = aktor_main(main_app(async |app| {
        let db = app.start(part("db", &log), ()).await;
        drop(crash(&db).push());

        pending::<()>().await
    }));

    let text = failed(timeout(Duration::from_secs(5), started).await.unwrap());
    let first = text.lines().next().unwrap();
    assert!(
        first.contains("\"db\"") && first.contains("crash"),
        "{text}"
    );
}

#[tokio::test]
async fn crash_seen_by_my_own_call() {
    let app = empty_app().await;

    for _ in 0..200 {
        let log = Log::default();
        let started = aktor_runner(
            &app,
            runner(async |server| -> ErResult<(), BootErr> {
                let history = server.start(part("history", &log), ()).await;
                crash(&history).await.er("read the history")?;

                Ok(())
            }),
        )
        .await;

        let text = failed(started);
        assert!(text.contains("history lost its disk"), "{text}");
    }
}

#[tokio::test]
async fn question_mark_closes_main() {
    let log = Log::default();
    let started = aktor_main(main_app(async |app| -> ErResult<(), BootErr> {
        app.start(part("db", &log), ()).await;
        "nope".parse::<u16>().er("read the port")?;

        Ok(())
    }))
    .await;

    assert_eq!(said(started).0.0, "read the port");
    assert_eq!(ended(&log), ["db"]);
}

#[tokio::test]
async fn foreign_handle() {
    let app = empty_app().await;
    let log = Log::default();
    let first = aktor_runner(
        &app,
        runner(async |server| server.start(part("history", &log), ()).await),
    )
    .await
    .unwrap();

    let started = aktor_runner(
        &app,
        runner(async |server| server.start(broken("files"), &*first).await),
    )
    .await;

    let Err((AktorStartError::NeverRan, text)) = started else {
        panic!("files started with another runner's handle");
    };
    assert!(text.contains("files") && text.contains("history"), "{text}");
}

#[tokio::test]
async fn work_ends_before_the_start_does() {
    let log = Log::default();
    let running = aktor_runner(
        &empty_app().await,
        runner(async |server| {
            let numbers = aktor_thread_async(
                server,
                thread("numbers", AktorAtStop::MustFinish),
                async |_| ErOk::<_, OpenErr>(5),
                |went| went,
            );
            let late = server.start(slow("late", &log), ()).await;
            assert_eq!(length(&late).await.unwrap(), 4);

            numbers
        }),
    )
    .await
    .unwrap();

    let missing = "the work ended during the start and never closed its runner";
    soon(missing, running.closed()).await.unwrap();
    assert!(matches!(running.result().await, AktorWent::Done(5)));
}

#[tokio::test]
async fn start_can_wait_for_work() {
    let (send, answer) = oneshot::channel();
    let app = empty_app().await;
    let started = aktor_runner(
        &app,
        runner(async |server| -> ErResult<_, BootErr> {
            aktor_thread_async(
                server,
                thread("lobby", AktorAtStop::CanBeCut),
                async move |_| {
                    let _ = send.send("ready");
                    pending::<()>().await
                },
                |_| {},
            );
            answer.await.er("the lobby never answered")
        }),
    );
    let running = timeout(Duration::from_secs(5), started).await.unwrap();
    assert_eq!(*running.unwrap(), "ready");
}

#[tokio::test]
async fn join_closes_in_call_order() {
    let log = Log::default();
    let running = aktor_runner(
        &empty_app().await,
        runner(async |server| {
            tokio::join!(
                server.start(slow("first", &log), ()),
                server.start(part("second", &log), ()),
            )
        }),
    )
    .await
    .unwrap();

    running.close_now().await.unwrap();
    assert_eq!(ended(&log), ["second", "first"]);
}

#[tokio::test]
async fn join_when_one_fails() {
    let log = Log::default();
    let app = empty_app().await;
    let started = aktor_runner(
        &app,
        runner(async |server| -> ErResult<(), BootErr> {
            let history = server.start(part("history", &log), ()).await;
            let (files, _) = tokio::join!(
                server.start(broken("files"), &history),
                server.start(never_up("other"), &history),
            );
            files.er("files")?;

            Ok(())
        }),
    );

    let missing = "the start next to the failed one never ended";
    let text = failed(soon(missing, started).await);
    assert!(text.contains("read only"), "{text}");
}

#[tokio::test]
async fn failed_start_keeps_the_process() {
    if std::env::var_os("AKTOR_TEST_CASE").is_none() {
        let output = process::run_process("failed_start_keeps_the_process", "failed start");
        let printed = String::from_utf8_lossy(&output.stdout);
        assert!(printed.contains("still here"), "{printed}");
        return;
    }

    let started = aktor_main(AktorMainSetup {
        start: async |app| -> ErResult<(), BootErr> {
            let db = app.start(part("db", &Log::default()), ()).await;
            app.start(broken("ui"), &db).await.er("ui")?;

            Ok(())
        },
        on_failure: Box::new(|(_, report)| eprintln!("{report}")),
        on_close: Box::new(|_| {}),
        grace: Duration::from_millis(300),
        process: AktorProcess::Exit,
    })
    .await;
    said(started);

    sleep(Duration::from_secs(2)).await;
    println!("still here");
}

#[tokio::test]
async fn stuck_end_during_rollback() {
    if std::env::var_os("AKTOR_TEST_CASE").is_none() {
        let output = process::run_process("stuck_end_during_rollback", "rollback");
        let printed = String::from_utf8_lossy(&output.stdout);
        assert!(
            printed.contains("left running at shutdown for db"),
            "{printed}"
        );
        return;
    }

    let db = AktorNew {
        name: "db".into(),
        kind: kind(),
        start: AktorStart::Ready(async || Part("db")),
        end: |_| std::thread::sleep(Duration::from_secs(5)),
    };
    let started = aktor_main(AktorMainSetup {
        start: async |app| -> ErResult<(), BootErr> {
            let db = app.start(db, ()).await;
            app.start(broken("ui"), &db).await.er("ui")?;

            Ok(())
        },
        on_failure: Box::new(|(_, report)| eprintln!("{report}")),
        on_close: Box::new(|_| {}),
        grace: Duration::from_millis(150),
        process: AktorProcess::Exit,
    })
    .await;

    println!("{}", said(started).1);
}

#[tokio::test]
async fn cancelled_boot_reports_drop_panic() {
    struct Guard;
    impl Drop for Guard {
        fn drop(&mut self) {
            panic!("boot cleanup failed");
        }
    }

    let (sent, closed) = oneshot::channel();
    let mut starting = Box::pin(aktor_main(AktorMainSetup {
        start: async |_| {
            let _guard = Guard;
            pending::<()>().await
        },
        on_failure: Box::new(|(_, report)| eprintln!("{report}")),
        on_close: Box::new(move |closed| sent.send(closed).unwrap()),
        grace: Duration::from_secs(1),
        process: AktorProcess::KeepRunning,
    }));

    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    assert!(starting.as_mut().poll(&mut cx).is_pending());
    drop(starting);
    let report = closed.await.unwrap().unwrap_err().1;
    assert!(report.contains("boot cleanup failed"), "{report}");
}

#[tokio::test]
async fn dropped_start() {
    let app = empty_app().await;
    let log = Log::default();

    for answers in [true, false] {
        let started = aktor_runner(
            &app,
            runner(async |server| -> ErResult<(), BootErr> {
                let history = server.start(part("history", &log), ()).await;
                let files = server.start(never_up("files"), &history);

                let waited = timeout(Duration::from_millis(50), files).await;
                if answers {
                    waited.er("files took too long")?;
                }
                Ok(())
            }),
        )
        .await;

        if answers {
            assert_eq!(said(started).0.0, "files took too long");
        } else {
            let text = failed(started);
            assert!(text.contains("\"files\""), "{text}");
        }
    }
}

#[tokio::test]
async fn dropped_from_outside() {
    let log = Log::default();
    let (told, failed) = oneshot::channel();
    let (up, history_is_up) = oneshot::channel();
    let app = empty_app().await;
    let started = aktor_runner(
        &app,
        AktorRunnerSetup {
            start: async |server| {
                let history = server.start(part("history", &log), ()).await;
                up.send(()).unwrap();
                server.start(never_up("files"), &history).await;
            },
            on_close: AktorOnClose::Tell(Box::new(|closed| told.send(closed.is_err()).unwrap())),
            grace: AktorGrace::Own(Duration::from_secs(1)),
        },
    );

    tokio::select! {
        _ = started => panic!("files came up"),
        up = history_is_up => up.unwrap(),
    }
    assert!(!failed.await.unwrap());
    assert_eq!(ended(&log), ["history"]);
}

#[tokio::test]
async fn swallowed_failure() {
    let log = Log::default();
    let started = aktor_runner(
        &empty_app().await,
        runner(async |server| {
            let history = server.start(part("history", &log), ()).await;
            let _ = server.start(broken("files"), &history).await;
        }),
    )
    .await;

    let text = failed(started);
    assert!(text.contains("read only"), "{text}");
}

#[tokio::test]
async fn panic_in_the_function() {
    let log = Log::default();
    let closing = log.clone();
    let started = tokio::spawn(aktor_main(main_app(async move |app| {
        app.start(part("db", &closing), ()).await;
        if true {
            panic!("bad boot");
        }
    })));

    assert!(started.await.is_err_and(|error| error.is_panic()));
    assert_eq!(ended(&log), ["db"]);
}

#[derive(Debug)]
enum OwnError {
    Open,
}
impl std::fmt::Display for OwnError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{self:?}")
    }
}
impl Error for OwnError {}
impl From<(OpenErr, String)> for OwnError {
    fn from(_: (OpenErr, String)) -> Self {
        Self::Open
    }
}

#[tokio::test]
async fn own_error_gets_the_rest_of_the_report() {
    let log = Log::default();
    let started = aktor_runner(
        &empty_app().await,
        runner(async |server| -> Result<(), OwnError> {
            let history = server.start(part("history", &log), ()).await;
            server.start(broken("files"), &history).await?;

            Ok(())
        }),
    )
    .await;

    let (OwnError::Open, text) = said(started);
    assert!(text.contains("read only"), "{text}");
}

#[tokio::test]
async fn boxed_error() {
    let started = aktor_main(main_app(async |_| -> Result<(), Box<dyn Error>> {
        "nope".parse::<u16>()?;
        Ok(())
    }))
    .await;

    let (_, text) = said(started);
    assert!(text.contains("invalid digit"), "{text}");
}

async fn boot(server: &AktorRunnerStarting) -> AktorInRunner<Plain> {
    let log = Log::default();
    server.start(part("history", &log), ()).await
}

#[tokio::test]
async fn kept_in_a_struct() {
    struct Player {
        runner: AktorRunnerOf<Part>,
    }

    let app = empty_app().await;
    let runner = tokio::spawn(async move { aktor_runner(&app, runner(boot)).await });
    let player = Player {
        runner: runner.await.unwrap().unwrap(),
    };
    let history = (*player.runner).clone();
    assert_eq!(length(&player.runner).await.unwrap(), 7);

    drop(player);
    let ended = async { while length(&history).await.is_ok() {} };
    timeout(Duration::from_secs(5), ended).await.unwrap();
}

struct Spare;

#[aktor(role = Spare)]
async fn spare_length(part: &Part) -> usize {
    part.0.len()
}

#[tokio::test]
async fn roles_and_ready_values() {
    let first = AktorNew {
        name: "first".into(),
        kind: kind(),
        start: AktorStart::TryOpened(async || -> ErResult<_, OpenErr> {
            Ok(AktorOpened {
                state: Part("first"),
                opened: 85,
            })
        }),
        end: (),
    };

    let running = aktor_runner(
        &empty_app().await,
        runner(async |server| {
            let (_, ready) = server.start(first, ()).await.unwrap();
            assert_eq!(ready, 85);

            let spare = AktorRole {
                actor: part("spare", &Log::default()),
                role: Spare,
            };
            server.start(spare, ()).await
        }),
    )
    .await
    .unwrap();

    assert_eq!(spare_length(&running).await.unwrap(), 5);
}
