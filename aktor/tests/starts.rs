#![cfg(not(target_family = "wasm"))]

pub mod support;

use aktor::*;
use er::*;
use std::{
    future::pending,
    sync::{Arc, Mutex},
    time::Duration,
};
use support::{process, soon, task_setup, test_app, test_runner};
use tokio::{sync::oneshot, time::sleep};

type Log = Arc<Mutex<Vec<&'static str>>>;

struct Part(&'static str);

#[aktor]
async fn crash(part: &Part) -> usize {
    panic!("{} lost its disk", part.0);
}

#[aktor]
async fn length(part: &Part) -> usize {
    part.0.len()
}

#[derive(Er)]
struct OpenErr;

fn part(name: &'static str, log: &Log) -> impl AktorDefinition<Aktor<Part>> + use<> {
    let log = log.clone();

    AktorNew {
        name: name.into(),
        kind: AktorKind::TokioThread,
        start: AktorStart::Ready(async move || Part(name)),
        end: move |_| log.lock().unwrap().push(name),
    }
}

fn slow(name: &'static str, log: &Log) -> impl AktorDefinition<Aktor<Part>> + use<> {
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

fn broken() -> impl AktorTryDefinition<Aktor<Part>, OpenErr> {
    AktorNew {
        name: "files".into(),
        kind: AktorKind::TokioThread,
        start: AktorStart::Try(async || -> ErResult<Part, OpenErr> {
            er_bail!(OpenErr, "the folder is read only")
        }),
        end: (),
    }
}

fn stuck() -> impl AktorDefinition<Aktor<Part>> {
    AktorNew {
        name: "stuck".into(),
        kind: AktorKind::TokioThread,
        start: AktorStart::Ready(async || pending::<Part>().await),
        end: (),
    }
}

#[tokio::test]
async fn failed_start_keeps_the_app() -> ErTest {
    let app = test_app(Duration::from_secs(5));
    let db = aktor_start(&app, part("db", &Log::default()))
        .await
        .er_test()?;

    let (error, report) = aktor_start(&app, broken()).await.err().unwrap();
    assert!(matches!(error, AktorStartError::Failed(OpenErr)));
    assert!(report.contains("read only"), "{report}");

    assert_eq!(length(&db).await, 2);
    app.close_now().await.er_test()?;
    Ok(())
}

#[tokio::test]
async fn failed_start_keeps_the_runner() -> ErTest {
    let app = test_app(Duration::from_secs(5));
    let runner = test_runner(&app);
    let db = aktor_start(&runner, part("db", &Log::default()))
        .await
        .er_test()?;

    let (sent, failed) = oneshot::channel();
    let files = AktorNew {
        name: "files".into(),
        kind: AktorKind::TokioTask {
            runtime: tokio::runtime::Handle::current(),
        },
        start: AktorStart::Try(async move || -> ErResult<(), OpenErr> {
            sent.send(()).unwrap();
            er_bail!(OpenErr)
        }),
        end: (),
    };

    let starting = aktor_start(&runner, files);
    failed.await?;
    let (error, _) = starting.await.err().unwrap();
    assert!(matches!(error, AktorStartError::Failed(OpenErr)));
    assert_eq!(length(&db).await?, 2);
    Ok(())
}

#[tokio::test]
async fn panic_in_start_keeps_the_app() -> ErTest {
    let app = test_app(Duration::from_secs(5));
    let db = aktor_start(&app, part("db", &Log::default()))
        .await
        .er_test()?;
    let bad = AktorNew {
        name: "bad".into(),
        kind: AktorKind::TokioThread,
        start: AktorStart::Ready(async || -> Part { panic!("no such folder") }),
        end: (),
    };

    let (error, report) = aktor_start(&app, bad).await.err().unwrap();
    assert!(matches!(error, AktorStartError::Crashed), "{error:?}");
    assert!(report.contains("no such folder"), "{report}");

    assert_eq!(length(&db).await, 2);
    Ok(())
}

#[tokio::test]
async fn cancelled_start_keeps_the_app() -> ErTest {
    let app = test_app(Duration::from_secs(5));
    let db = aktor_start(&app, part("db", &Log::default()))
        .await
        .er_test()?;

    let polled = tokio::time::timeout(Duration::from_millis(20), aktor_start(&app, stuck())).await;
    assert!(polled.is_err());
    drop(aktor_start(&app, stuck()));

    assert_eq!(length(&db).await, 2);
    soon("a cancelled start held the app open", app.close_now())
        .await
        .er_test()?;
    Ok(())
}

#[tokio::test]
async fn cancelled_start_reports_its_error() -> ErTest {
    let (sent, mut failures) = tokio::sync::mpsc::unbounded_channel();
    let app = aktor_app(AktorAppSetup {
        on_failure: Box::new(move |(_, report)| sent.send(report).unwrap()),
        on_close: Box::new(|_| {}),
        grace: AktorLimit::For(Duration::from_secs(5)),
        process: AktorProcess::KeepRunning,
    });
    let (up, started) = oneshot::channel();
    let db = AktorNew {
        name: "db".into(),
        kind: AktorKind::TokioThread,
        start: AktorStart::Try(async move || -> ErResult<Part, OpenErr> {
            up.send(()).unwrap();
            std::thread::sleep(Duration::from_millis(50));
            er_bail!(OpenErr, "the disk is gone")
        }),
        end: (),
    };

    let starting = aktor_start(&app, db);
    started.await?;
    drop(starting);

    let report = soon("nobody heard about the failed start", failures.recv()).await;
    assert!(report.unwrap().contains("the disk is gone"));
    Ok(())
}

#[tokio::test]
async fn cancel_after_start_runs_end() -> ErTest {
    let app = test_app(Duration::from_secs(5));
    let (up, started) = oneshot::channel();
    let (ending, ended) = oneshot::channel();
    let db = AktorNew {
        name: "db".into(),
        kind: AktorKind::TokioThread,
        start: AktorStart::Ready(async move || up.send(()).unwrap()),
        end: move |()| ending.send(()).unwrap(),
    };

    let starting = aktor_start(&app, db);
    started.await?;
    drop(starting);

    soon("`end` never ran", ended).await?;
    assert!(!app.is_closed());
    Ok(())
}

#[tokio::test]
async fn failed_start_waits_for_cleanup() {
    struct Lock(Log);
    impl Drop for Lock {
        fn drop(&mut self) {
            std::thread::sleep(Duration::from_millis(50));
            self.0.lock().unwrap().push("unlocked");
        }
    }

    let app = test_app(Duration::from_secs(5));
    let log = Log::default();
    let lock = Lock(log.clone());
    let db = AktorNew {
        name: "db".into(),
        kind: AktorKind::TokioThread,
        start: AktorStart::Try(async move || -> ErResult<Part, OpenErr> {
            let _lock = lock;
            er_bail!(OpenErr, "already open")
        }),
        end: (),
    };

    assert!(aktor_start(&app, db).await.is_err());
    assert_eq!(*log.lock().unwrap(), ["unlocked"]);
}

#[tokio::test]
async fn crash_closes_the_app() {
    let app = test_app(Duration::from_secs(5));
    let log = Log::default();
    let _files = aktor_start(&app, part("files", &log)).await.unwrap();
    let db = aktor_start(&app, part("db", &log)).await.unwrap();

    drop(crash(&db).push());
    let (_, report) = soon("the crash left the app open", app.closed())
        .await
        .unwrap_err();
    assert!(report.contains("db lost its disk"), "{report}");
    assert!(log.lock().unwrap().contains(&"files"));
}

#[tokio::test]
async fn crash_closes_the_runner() {
    let app = test_app(Duration::from_secs(5));
    let runner = test_runner(&app);
    let db = aktor_start(&runner, part("db", &Log::default()))
        .await
        .unwrap();

    assert_eq!(crash(&db).await, Err(AktorRunnerEnded));
    let (_, report) = soon("the crash left the runner open", runner.closed())
        .await
        .unwrap_err();
    assert!(report.contains("db lost its disk"), "{report}");
    assert!(!app.is_closed());
}

#[tokio::test]
async fn closed_app_starts_nothing() {
    let app = test_app(Duration::from_secs(5));
    drop(app.close_now().await);

    let (error, _) = aktor_start(&app, part("late", &Log::default()))
        .await
        .err()
        .unwrap();
    assert!(matches!(error, AktorStartError::Stopped), "{error:?}");
}

#[tokio::test]
async fn close_cancels_a_pending_start() -> ErTest {
    let app = test_app(Duration::from_secs(5));
    let starting = aktor_start(&app, stuck());
    let closing = app.close_now();

    let (error, _) = soon("the start kept waiting", starting)
        .await
        .err()
        .unwrap();
    assert!(matches!(error, AktorStartError::Stopped), "{error:?}");
    soon("the app kept waiting", closing).await.er_test()?;
    Ok(())
}

#[tokio::test]
async fn closes_in_call_order() -> ErTest {
    let app = test_app(Duration::from_secs(5));
    let log = Log::default();

    let (first, second) = tokio::join!(
        aktor_start(&app, slow("first", &log)),
        aktor_start(&app, part("second", &log)),
    );
    first.er_test()?;
    second.er_test()?;

    app.close_now().await.er_test()?;
    assert_eq!(*log.lock().unwrap(), ["second", "first"]);
    Ok(())
}

#[tokio::test]
async fn failed_start_keeps_the_process() {
    if std::env::var_os("AKTOR_TEST_CASE").is_none() {
        let output = process::run_process("failed_start_keeps_the_process", "failed start");
        let printed = String::from_utf8_lossy(&output.stdout);
        assert!(printed.contains("still here"), "{printed}");
        return;
    }

    let app = aktor_app(AktorAppSetup {
        on_failure: Box::new(|(_, report)| eprintln!("{report}")),
        on_close: Box::new(|_| {}),
        grace: AktorLimit::For(Duration::from_millis(300)),
        process: AktorProcess::Exit,
    });
    assert!(aktor_start(&app, broken()).await.is_err());

    sleep(Duration::from_secs(2)).await;
    println!("still here");
}

#[tokio::test]
async fn single_actor_runner() -> ErTest {
    struct Player {
        history: AktorRunnerOf<Part>,
    }

    let app = test_app(Duration::from_secs(5));
    let history = aktor_start(test_runner(&app), part("history", &Log::default()));
    let player = Player {
        history: history.await.er_test()?,
    };
    let handle = (*player.history).clone();
    assert_eq!(length(&player.history).await?, 7);

    drop(player);
    let ended = async { while length(&handle).await.is_ok() {} };
    soon("dropping the runner left the actor running", ended).await;
    Ok(())
}

#[tokio::test]
async fn inside_checks_the_runner() -> ErTest {
    let app = test_app(Duration::from_secs(5));
    let (one, two) = (test_runner(&app), test_runner(&app));
    let db = aktor_start(&one, part("db", &Log::default()))
        .await
        .er_test()?;

    let inside = one.inside(&db);
    let setup = task_setup("asks", AktorTaskKind::TokioThread, AktorAtStop::CanBeCut);
    let asks = async move |_| AktorDone(length(&inside).await);
    assert_eq!(
        aktor_task(&one, setup, asks, AktorReturn).answer.await,
        Ok(2)
    );

    two.inside(&db);
    let (_, report) = two.closed().await.unwrap_err();
    assert!(report.contains("another app or runner"), "{report}");
    Ok(())
}

struct Spare;

#[aktor(role = Spare)]
async fn spare_length(part: &Part) -> usize {
    part.0.len()
}

#[tokio::test]
async fn roles_and_ready_values() -> ErTest {
    let app = test_app(Duration::from_secs(5));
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
    let (_, ready) = aktor_start(&app, first).await.er_test()?;
    assert_eq!(ready, 85);

    let spare = AktorRole {
        actor: part("spare", &Log::default()),
        role: Spare,
    };
    let spare = aktor_start(&app, spare).await.er_test()?;
    assert_eq!(spare_length(&spare).await, 5);
    Ok(())
}
