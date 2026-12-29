#![cfg(not(target_family = "wasm"))]

pub mod support;

use aktor::*;
use er::*;
use std::{
    error::Error,
    future::pending,
    sync::{Arc, Mutex},
    time::Duration,
};
use support::{main_setup, process, runner_app, runner_setup, soon, thread_setup};
use tokio::{
    sync::oneshot,
    time::{sleep, timeout},
};

type Log = Arc<Mutex<Vec<&'static str>>>;

struct Part(&'static str);
type PartActor = Aktor<Part>;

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

fn part(name: &'static str, log: &Log) -> impl AktorDefinition<PartActor> + use<> {
    let log = log.clone();

    AktorNew {
        name: name.into(),
        kind: AktorKind::TokioThread,
        start: AktorStart::Ready(async move || Part(name)),
        end: move |_| log.lock().unwrap().push(name),
    }
}

fn slow(name: &'static str, log: &Log) -> impl AktorDefinition<PartActor> + use<> {
    let log = log.clone();

    AktorNew {
        name: name.into(),
        kind: AktorKind::TokioThread,
        start: AktorStart::Ready(async move || {
            sleep(Duration::from_millis(100)).await;
            Part(name)
        }),
        end: move |_| log.lock().unwrap().push(name),
    }
}

fn broken(name: &'static str) -> impl AktorTryDefinition<PartActor, OpenErr, PartActor> {
    AktorNew {
        name: name.into(),
        kind: AktorKind::TokioThread,
        start: AktorStart::Try(async move |_: PartActor| -> ErResult<Part, OpenErr> {
            er_bail!(OpenErr, "the folder is read only")
        }),
        end: (),
    }
}

fn pending_start(name: &'static str) -> impl AktorDefinition<PartActor, PartActor> {
    AktorNew {
        name: name.into(),
        kind: AktorKind::TokioThread,
        start: AktorStart::Ready(async |_: PartActor| pending::<Part>().await),
        end: (),
    }
}

fn crash_report<T, E>(started: Result<T, (AktorStartError<E>, String)>) -> String {
    let Err((AktorStartError::Crashed, text)) = started else {
        panic!("expected AktorStartError::Crashed");
    };

    text
}

fn start_error<T, E>(started: Result<T, (AktorStartError<E>, String)>) -> (E, String) {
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
        kind: AktorKind::TokioThread,
        start: AktorStart::Ready(async || Part("history")),
        end: async move |_| {
            sleep(Duration::from_millis(50)).await;
            closing.lock().unwrap().push("history");
            ErResult::<(), FlushErr>::Err(er_new!(FlushErr))
        },
    };

    let started = aktor_runner(
        &runner_app().await,
        runner_setup(async |server| -> ErResult<(), BootErr> {
            let history = server.start(history, ()).await;
            let files: Result<_, (OpenErr, String)> = server.start(broken("files"), &history).await;
            files.er("files")?;

            Ok(())
        }),
    )
    .await;

    let (BootErr(step), text) = start_error(started);
    assert_eq!(step, "files");
    assert!(
        text.contains("read only") && text.contains("FlushErr"),
        "{text}"
    );
    assert_eq!(*log.lock().unwrap(), ["history"]);
}

#[tokio::test]
async fn rollback_timeout_keeps_start_error() {
    let app = runner_app().await;

    for start_fails in [true, false] {
        let log = Log::default();
        let setup = runner_setup(async |server| -> ErResult<(), BootErr> {
            let history = server.start(part("history", &log), ()).await;
            drop(hang(&history).push());

            if start_fails {
                server.start(broken("files"), &history).await.er("mine")?;
            }
            "nope".parse::<u16>().er("mine")?;

            Ok(())
        });
        let started = aktor_runner(&app, setup).await;

        assert_eq!(start_error(started).0.0, "mine");
    }
}

#[tokio::test]
async fn crash_cancels_pending_start() {
    let log = Log::default();
    let started = aktor_main(main_setup(Duration::from_secs(1), async |app| {
        let db = app.start(part("db", &log), ()).await;
        drop(crash(&db).push());

        pending::<()>().await
    }));

    let text = crash_report(timeout(Duration::from_secs(5), started).await.unwrap());
    let first = text.lines().next().unwrap();
    assert!(
        first.contains("\"db\"") && first.contains("crash"),
        "{text}"
    );
}

#[tokio::test]
async fn crash_in_awaited_call() {
    let app = runner_app().await;

    for _ in 0..200 {
        let log = Log::default();
        let started = aktor_runner(
            &app,
            runner_setup(async |server| -> ErResult<(), BootErr> {
                let history = server.start(part("history", &log), ()).await;
                crash(&history).await.er("read the history")?;

                Ok(())
            }),
        )
        .await;

        let text = crash_report(started);
        assert!(text.contains("history lost its disk"), "{text}");
    }
}

#[tokio::test]
async fn question_mark_closes_main() {
    let log = Log::default();
    let started = aktor_main(main_setup(
        Duration::from_secs(1),
        async |app| -> ErResult<(), BootErr> {
            app.start(part("db", &log), ()).await;
            "nope".parse::<u16>().er("read the port")?;

            Ok(())
        },
    ))
    .await;

    assert_eq!(start_error(started).0.0, "read the port");
    assert_eq!(*log.lock().unwrap(), ["db"]);
}

#[tokio::test]
async fn foreign_handle() {
    let app = runner_app().await;
    let log = Log::default();
    let first = aktor_runner(
        &app,
        runner_setup(async |server| server.start(part("history", &log), ()).await),
    )
    .await
    .unwrap();

    let started = aktor_runner(
        &app,
        runner_setup(async |server| server.start(broken("files"), &*first).await),
    )
    .await;

    let Err((AktorStartError::NeverRan, text)) = started else {
        panic!("files started with another runner's handle");
    };
    assert!(text.contains("files") && text.contains("history"), "{text}");
}

#[tokio::test]
async fn work_ends_during_start() {
    let log = Log::default();
    let mut running = aktor_runner(
        &runner_app().await,
        runner_setup(async |server| {
            let numbers = aktor_thread_async(
                server,
                thread_setup("numbers", AktorAtStop::MustFinish),
                async |_| ErOk::<_, OpenErr>(5),
                AktorReturn,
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
    assert!(matches!((&mut running.answer).await, Ok(5)));
}

#[tokio::test]
async fn start_can_wait_for_work() {
    let (send, answer) = oneshot::channel();
    let app = runner_app().await;
    let started = aktor_runner(
        &app,
        runner_setup(async |server| -> ErResult<_, BootErr> {
            aktor_thread_async(
                server,
                thread_setup("lobby", AktorAtStop::CanBeCut),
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
        &runner_app().await,
        runner_setup(async |server| {
            tokio::join!(
                server.start(slow("first", &log), ()),
                server.start(part("second", &log), ()),
            )
        }),
    )
    .await
    .unwrap();

    running.close_now().await.unwrap();
    assert_eq!(*log.lock().unwrap(), ["second", "first"]);
}

#[tokio::test]
async fn failed_start_cancels_sibling() {
    let log = Log::default();
    let app = runner_app().await;
    let started = aktor_runner(
        &app,
        runner_setup(async |server| -> ErResult<(), BootErr> {
            let history = server.start(part("history", &log), ()).await;
            let (files, _) = tokio::join!(
                server.start(broken("files"), &history),
                server.start(pending_start("other"), &history),
            );
            files.er("files")?;

            Ok(())
        }),
    );

    let missing = "the start next to the failed one never ended";
    let text = crash_report(soon(missing, started).await);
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
        grace: AktorLimit::For(Duration::from_millis(300)),
        process: AktorProcess::Exit,
    })
    .await;
    start_error(started);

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
        kind: AktorKind::TokioThread,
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
        grace: AktorLimit::For(Duration::from_millis(150)),
        process: AktorProcess::Exit,
    })
    .await;

    println!("{}", start_error(started).1);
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
        grace: AktorLimit::For(Duration::from_secs(1)),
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
    let app = runner_app().await;
    let log = Log::default();

    for propagate_timeout in [true, false] {
        let started = aktor_runner(
            &app,
            runner_setup(async |server| -> ErResult<(), BootErr> {
                let history = server.start(part("history", &log), ()).await;
                let files = server.start(pending_start("files"), &history);

                let result = timeout(Duration::from_millis(50), files).await;
                if propagate_timeout {
                    result.er("files took too long")?;
                }
                Ok(())
            }),
        )
        .await;

        if propagate_timeout {
            assert_eq!(start_error(started).0.0, "files took too long");
        } else {
            let text = crash_report(started);
            assert!(text.contains("\"files\""), "{text}");
        }
    }
}

#[tokio::test]
async fn dropped_from_outside() {
    let log = Log::default();
    let (notify, failed) = oneshot::channel();
    let (ready, history_started) = oneshot::channel();
    let app = runner_app().await;
    let started = aktor_runner(
        &app,
        AktorRunnerSetup {
            start: async |server| {
                let history = server.start(part("history", &log), ()).await;
                ready.send(()).unwrap();
                server.start(pending_start("files"), &history).await;
            },
            on_close: AktorOnClose::Tell(Box::new(|closed| notify.send(closed.is_err()).unwrap())),
        },
    );

    tokio::select! {
        _ = started => panic!("files came up"),
        result = history_started => result.unwrap(),
    }
    assert!(!failed.await.unwrap());
    assert_eq!(*log.lock().unwrap(), ["history"]);
}

#[tokio::test]
async fn swallowed_failure() {
    let log = Log::default();
    let started = aktor_runner(
        &runner_app().await,
        runner_setup(async |server| {
            let history = server.start(part("history", &log), ()).await;
            let _ = server.start(broken("files"), &history).await;
        }),
    )
    .await;

    let text = crash_report(started);
    assert!(text.contains("read only"), "{text}");
}

#[tokio::test]
async fn panic_during_boot() {
    let log = Log::default();
    let closing = log.clone();
    let started = tokio::spawn(aktor_main(main_setup(
        Duration::from_secs(1),
        async move |app| -> () {
            app.start(part("db", &closing), ()).await;
            panic!("bad boot");
        },
    )));

    assert!(started.await.is_err_and(|error| error.is_panic()));
    assert_eq!(*log.lock().unwrap(), ["db"]);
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
async fn custom_error_keeps_report() {
    let log = Log::default();
    let started = aktor_runner(
        &runner_app().await,
        runner_setup(async |server| -> Result<(), OwnError> {
            let history = server.start(part("history", &log), ()).await;
            server.start(broken("files"), &history).await?;

            Ok(())
        }),
    )
    .await;

    let (OwnError::Open, text) = start_error(started);
    assert!(text.contains("read only"), "{text}");
}

#[tokio::test]
async fn boxed_error() {
    let started = aktor_main(main_setup(
        Duration::from_secs(1),
        async |_| -> Result<(), Box<dyn Error>> {
            "nope".parse::<u16>()?;
            Ok(())
        },
    ))
    .await;

    let (_, text) = start_error(started);
    assert!(text.contains("invalid digit"), "{text}");
}

async fn boot(server: &AktorRunnerStarting) -> AktorInRunner<PartActor> {
    let log = Log::default();
    server.start(part("history", &log), ()).await
}

#[tokio::test]
async fn drop_player_stops_runner() {
    struct Player {
        runner: AktorRunnerOf<Part>,
    }

    let app = runner_app().await;
    let starting = tokio::spawn(async move { aktor_runner(&app, runner_setup(boot)).await });
    let player = Player {
        runner: starting.await.unwrap().unwrap(),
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
        kind: AktorKind::TokioThread,
        start: AktorStart::TryOpened(async || -> ErResult<_, OpenErr> {
            Ok(AktorOpened {
                state: Part("first"),
                opened: 85,
            })
        }),
        end: (),
    };

    let running = aktor_runner(
        &runner_app().await,
        runner_setup(async |server| {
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
