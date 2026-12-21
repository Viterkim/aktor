#![cfg(not(target_family = "wasm"))]

#[path = "support/process.rs"]
mod process;

use aktor::*;
use er::*;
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
    AktorKind::TokioThread(AktorStuck::Kill)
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

type Closed = fn(AktorShutdownReport);

fn runner<F, S>(start: F) -> AktorRunnerSetup<F, Closed, S>
where
    F: AsyncFnOnce(&AktorRunnerStarting) -> S,
{
    AktorRunnerSetup {
        start,
        on_close: |_| {},
        grace: Duration::from_secs(1),
    }
}

fn main_app<F, S>(start: F) -> AktorMainSetup<F, Closed, S>
where
    F: AsyncFnOnce(&AktorMainStarting) -> S,
{
    AktorMainSetup {
        start,
        on_close: |_| {},
        grace: AktorGrace {
            duration: Duration::from_secs(1),
            process: AktorProcess::KeepRunning,
        },
    }
}

async fn empty_app() -> AktorMain<()> {
    aktor_main(main_app(async |_| {})).await.unwrap()
}

fn ended(log: &Log) -> Vec<&'static str> {
    log.lock().unwrap().clone()
}

fn failed<T, E>(started: Result<T, (AktorStartError<E>, String)>) -> String {
    let Err((AktorStartError::Failed, text)) = started else {
        panic!("expected AktorStartError::Failed");
    };

    text
}

fn said<T, E>(started: Result<T, (AktorStartError<E>, String)>) -> (E, String) {
    let Err((AktorStartError::Application(error), text)) = started else {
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
        let started = aktor_runner(&app, AktorRunnerSetup { grace, ..setup }).await;

        assert_eq!(said(started).0.0, "mine");
    }
}

#[tokio::test]
async fn crash_drops_the_function() {
    let log = Log::default();
    let started = aktor_main(main_app(async |app| -> ErResult<(), BootErr> {
        let db = app.start(part("db", &log), ()).await;
        drop(crash(&db).push());

        pending().await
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

        assert!(failed(started).contains("history lost its disk"));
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

    let text = failed(started);
    assert!(text.contains("files") && text.contains("history"), "{text}");
}

#[tokio::test]
async fn work_ends_before_the_start_does() {
    let log = Log::default();
    let numbers = AktorWorkNew {
        name: "numbers".into(),
        kind: kind(),
        work: async || ErOk::<_, OpenErr>(5),
        job: AktorJob::FinishBeforeEnd,
    };

    let running = aktor_runner(
        &empty_app().await,
        runner(async |server| -> ErResult<_, BootErr> {
            let numbers = server.start(numbers, ()).await;
            let late = server.start(slow("late", &log), ()).await;
            assert_eq!(length(&late).await.unwrap(), 4);

            Ok(numbers)
        }),
    )
    .await
    .unwrap();

    assert_eq!(running.result().await.unwrap(), 5);
}

#[tokio::test]
async fn start_can_wait_for_work() {
    let (send, answer) = oneshot::channel();
    let lobby = AktorWorkNew {
        name: "lobby".into(),
        kind: kind(),
        work: async move || {
            let _ = send.send("ready");
            pending::<()>().await
        },
        job: AktorJob::DropAtStop,
    };

    let app = empty_app().await;
    let started = aktor_runner(
        &app,
        runner(async |server| -> ErResult<_, BootErr> {
            server.start(lobby, ()).await;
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
        runner(async |server| -> ErResult<_, BootErr> {
            let (first, second) = tokio::join!(
                server.start(slow("first", &log), ()),
                server.start(part("second", &log), ()),
            );

            Ok((first, second))
        }),
    )
    .await
    .unwrap();

    running.close_now().await;
    assert_eq!(ended(&log), ["second", "first"]);
}

#[tokio::test]
async fn join_when_one_fails() {
    let log = Log::default();
    let started = aktor_runner(
        &empty_app().await,
        runner(async |server| -> ErResult<(), BootErr> {
            let history = server.start(part("history", &log), ()).await;
            let (files, _) = tokio::join!(
                server.start(broken("files"), &history),
                server.start(never_up("other"), &history),
            );
            files.er("files")?;

            Ok(())
        }),
    )
    .await;

    assert!(failed(started).contains("read only"));
}

#[tokio::test]
async fn failed_start_keeps_the_process() {
    if std::env::var_os("AKTOR_TEST_CASE").is_none() {
        let output = process::run_process("failed_start_keeps_the_process", "failed start");
        assert!(String::from_utf8_lossy(&output.stdout).contains("still here"));
        return;
    }

    let started = aktor_main(AktorMainSetup {
        start: async |app| -> ErResult<(), BootErr> {
            let db = app.start(part("db", &Log::default()), ()).await;
            app.start(broken("ui"), &db).await.er("ui")?;

            Ok(())
        },
        on_close: |_| {},
        grace: AktorGrace {
            duration: Duration::from_millis(300),
            process: AktorProcess::End,
        },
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
        assert!(
            String::from_utf8_lossy(&output.stdout).contains("left running at shutdown for db")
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
        on_close: |_| {},
        grace: AktorGrace {
            duration: Duration::from_millis(150),
            process: AktorProcess::End,
        },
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

    let (sent, report) = oneshot::channel();
    let mut starting = Box::pin(aktor_main(AktorMainSetup {
        start: async |_| {
            let _guard = Guard;
            pending::<()>().await
        },
        on_close: move |report: AktorShutdownReport| sent.send(report.to_string()).unwrap(),
        grace: AktorGrace {
            duration: Duration::from_secs(1),
            process: AktorProcess::KeepRunning,
        },
    }));

    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    assert!(starting.as_mut().poll(&mut cx).is_pending());
    drop(starting);
    assert!(report.await.unwrap().contains("boot cleanup failed"));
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
            assert!(failed(started).contains("\"files\""));
        }
    }
}

#[tokio::test]
async fn dropped_from_outside() {
    let log = Log::default();
    let (told, report) = oneshot::channel();
    let app = empty_app().await;
    let started = aktor_runner(
        &app,
        AktorRunnerSetup {
            start: async |server| -> ErResult<(), BootErr> {
                let history = server.start(part("history", &log), ()).await;
                server.start(never_up("files"), &history).await;

                Ok(())
            },
            on_close: |report: AktorShutdownReport| told.send(report.failed()).unwrap(),
            grace: Duration::from_secs(1),
        },
    );

    assert!(timeout(Duration::from_millis(100), started).await.is_err());
    assert!(!report.await.unwrap());
    assert_eq!(ended(&log), ["history"]);
}

#[tokio::test]
async fn swallowed_failure() {
    let log = Log::default();
    let started = aktor_runner(
        &empty_app().await,
        runner(async |server| -> ErResult<(), BootErr> {
            let history = server.start(part("history", &log), ()).await;
            let _ = server.start(broken("files"), &history).await;

            Ok(())
        }),
    )
    .await;

    assert!(failed(started).contains("read only"));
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

    assert!(said(started).1.contains("invalid digit"));
}

async fn boot(server: &AktorRunnerStarting) -> AktorRunnerHandle<Plain> {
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
        start: AktorStart::Opened(async || AktorReady {
            state: Part("first"),
            ready: 85,
        }),
        end: (),
    };
    let length = AktorWorkNew {
        name: "length".into(),
        kind: kind(),
        work: async |_: Plain, spare: Aktor<Part, Spare>| {
            ErOk::<_, OpenErr>(spare_length(&spare).await)
        },
        job: AktorJob::FinishBeforeEnd,
    };

    let running = aktor_runner(
        &empty_app().await,
        runner(async |server| -> ErResult<_, BootErr> {
            let (first, ready) = server.start(first, ()).await;
            assert_eq!(ready, 85);

            let spare = AktorRole {
                actor: part("spare", &Log::default()),
                role: Spare,
            };
            let spare = server.start(spare, ()).await;
            Ok(server.start(length, (&first, &spare)).await)
        }),
    )
    .await
    .unwrap();

    assert_eq!(running.result().await.unwrap(), 5);
}
