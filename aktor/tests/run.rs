#![cfg(not(target_family = "wasm"))]

pub mod support;

use aktor::*;
use er::*;
use std::{future::pending, time::Duration};
use support::{process, soon, test_app, test_runner, thread_definition};
use tokio::sync::{mpsc, oneshot};

#[derive(Er)]
struct RunErr(&'static str);

#[aktor]
fn count(state: &u32) -> u32 {
    *state
}

#[aktor]
fn crash(_: &u32) -> u32 {
    panic!("lost the disk")
}

fn ends(
    end: impl FnOnce() -> ErResult<(), RunErr> + Send + 'static,
) -> impl AktorDefinition<Aktor<u32>> {
    AktorNew {
        name: "db".into(),
        kind: AktorKind::TokioThread,
        start: AktorStart::Ready(async || 7),
        end: move |_| end(),
    }
}

fn stuck(up: oneshot::Sender<()>) -> impl AktorDefinition<Aktor<u32>> {
    AktorNew {
        name: "stuck".into(),
        kind: AktorKind::TokioThread,
        start: AktorStart::Ready(async move || {
            up.send(()).unwrap();
            pending::<u32>().await
        }),
        end: (),
    }
}

fn listening_app() -> (AktorApp, mpsc::UnboundedReceiver<String>) {
    let (sent, failures) = mpsc::unbounded_channel();
    let app = aktor_app(AktorAppSetup {
        on_failure: Box::new(move |(_, report)| sent.send(report).unwrap()),
        on_close: Box::new(|_| {}),
        grace: AktorLimit::For(Duration::from_secs(5)),
        process: AktorProcess::KeepRunning,
    });

    (app, failures)
}

fn runner_to_app(app: &AktorApp) -> AktorRunner {
    aktor_runner(AktorRunnerSetup::InApp {
        app,
        on_close: AktorOnClose::ToApp,
    })
}

#[tokio::test]
async fn question_mark_closes_the_app() {
    let (ended, end) = oneshot::channel();
    let closed = aktor_run(
        test_app(Duration::from_secs(5)),
        async |app| -> ErResult<(), RunErr> {
            let db = ends(|| {
                ended.send(()).unwrap();
                Ok(())
            });
            aktor_start(app, db).await.er("start")?;
            er_bail!("no port")
        },
    )
    .await;

    assert!(closed.unwrap_err().1.contains("no port"));
    end.await.unwrap();
}

#[tokio::test]
async fn crash_in_a_call_ends_the_run() {
    let run = aktor_run(test_app(Duration::from_secs(5)), async |app| {
        let (release, held) = std::sync::mpsc::channel::<()>();
        let db = ends(move || {
            let _ = held.recv();
            Ok(())
        });
        aktor_start(app, db).await.unwrap();
        let other = aktor_start(app, thread_definition(7, 1)).await.unwrap();

        crash(&other).await;
        drop(release);
    });

    let (error, report) = soon("the run hung on a crashed actor", run)
        .await
        .unwrap_err();
    assert!(error.still_running.is_empty(), "{report}");
    assert!(report.contains("lost the disk"), "{report}");
}

#[tokio::test]
async fn dropped_run_closes_the_app() -> ErTest {
    let app = test_app(Duration::from_secs(5));
    drop(aktor_run(app.clone(), async |_| {}));
    soon("an unpolled run left the app open", app.closed())
        .await
        .er_test()?;

    let app = test_app(Duration::from_secs(5));
    let run = aktor_run(app.clone(), async |_| pending::<()>().await);
    assert!(
        tokio::time::timeout(Duration::from_millis(20), run)
            .await
            .is_err()
    );
    soon("a cancelled run left the app open", app.closed())
        .await
        .er_test()?;
    Ok(())
}

#[tokio::test]
async fn panic_in_run_waits_for_the_close() {
    let app = test_app(Duration::from_secs(5));
    let run = aktor_run(app.clone(), async |_| -> () { panic!("bad window") });

    let panicked = tokio::spawn(run).await.unwrap_err();
    assert!(panicked.is_panic());
    assert!(app.is_closed());
    assert!(app.closed().await.unwrap_err().1.contains("bad window"));
}

#[tokio::test]
async fn panic_in_run_fails_the_process() {
    if std::env::var_os("AKTOR_TEST_CASE").is_none() {
        let output = process::run_process("panic_in_run_fails_the_process", "panic");
        assert_eq!(output.status.code(), Some(1));
        return;
    }

    let app = aktor_app(AktorAppSetup {
        on_failure: Box::new(|_| {}),
        on_close: Box::new(|_| {}),
        grace: AktorLimit::For(Duration::from_secs(5)),
        process: AktorProcess::Exit,
    });
    let run = aktor_run(app, async |app| -> () {
        drop(app.close_now());
        panic!("bad window")
    });
    drop(run.await);
}

#[tokio::test]
async fn start_all_returns_the_runner() -> ErTest {
    struct Server {
        db: AktorInRunner<Aktor<u32>>,
    }

    let app = test_app(Duration::from_secs(5));
    let server: AktorRunner<Server> = aktor_start_all(
        test_runner(&app),
        async |runner| -> ErResult<Server, RunErr> {
            let db = aktor_start(runner, thread_definition(7, 1))
                .await
                .er("db")?;
            Ok(Server { db })
        },
    )
    .await
    .er_test()?;

    assert_eq!(count(&server.db).await?, 7);
    Ok(())
}

#[tokio::test]
async fn failed_start_all_waits_and_keeps_both_errors() -> ErTest {
    let (app, mut failures) = listening_app();
    let (ended, mut end) = oneshot::channel();

    let started = aktor_start_all(
        runner_to_app(&app),
        async |runner| -> ErResult<(), RunErr> {
            let db = ends(|| {
                std::thread::sleep(Duration::from_millis(50));
                ended.send(()).unwrap();
                er_bail!("the folder is still locked")
            });
            aktor_start(runner, db).await.er("db")?;
            er_bail!("no port")
        },
    );
    let (error, report) = started.await.err().unwrap();

    end.try_recv()?;
    assert!(matches!(error, AktorStartError::Failed(RunErr("no port"))));
    assert!(
        report.contains("no port") && report.contains("still locked"),
        "{report}"
    );

    app.close_now().await.er_test()?;
    assert!(failures.try_recv().is_err());
    Ok(())
}

#[tokio::test]
async fn crash_ends_start_all() {
    let app = test_app(Duration::from_secs(5));
    let started = aktor_start_all(test_runner(&app), async |runner| {
        let db = aktor_start(runner, thread_definition(7, 1)).await.unwrap();
        drop(crash(&db).push());
        pending::<()>().await
    });

    let (error, report) = soon("the boot outlived its runner", started)
        .await
        .err()
        .unwrap();
    assert!(matches!(error, AktorStartError::Crashed), "{error:?}");
    assert!(report.contains("lost the disk"), "{report}");
    assert!(!app.is_closed());
}

#[tokio::test]
async fn quit_ends_start_all() -> ErTest {
    let app = test_app(Duration::from_secs(5));
    let started = aktor_start_all(test_runner(&app), async |_| -> () {
        panic!("boot ran after quit")
    });

    let closing = app.close_now();
    let (started, closed) = tokio::join!(started, closing);
    let (error, _) = started.err().unwrap();
    assert!(matches!(error, AktorStartError::Stopped), "{error:?}");
    closed.er_test()?;
    Ok(())
}

#[tokio::test]
async fn cancelled_start_all_closes_the_first_actor() -> ErTest {
    let app = test_app(Duration::from_secs(5));
    let (up, starting) = oneshot::channel();
    let (ending, in_end) = oneshot::channel();
    let (release, hold) = std::sync::mpsc::channel::<()>();
    let (ended, mut end) = oneshot::channel();

    let db = ends(move || {
        ending.send(()).unwrap();
        let _ = hold.recv();
        ended.send(()).unwrap();
        Ok(())
    });
    let started = aktor_start_all(test_runner(&app), async |runner| {
        let _db = aktor_start(runner, db).await.unwrap();
        aktor_start(runner, stuck(up)).await.unwrap();
    });
    tokio::select! {
        _ = started => panic!("the second actor started"),
        up = starting => up?,
    }

    soon("the first actor kept running", in_end).await?;
    let closing = app.close_now();
    assert!(!app.is_closed());

    release.send(())?;
    soon("the app never closed", closing).await.er_test()?;
    end.try_recv()?;
    Ok(())
}

#[tokio::test]
async fn unpolled_start_all_closes_the_runner() {
    let app = test_app(Duration::from_secs(5));
    let (closed, runner_closed) = oneshot::channel();
    let runner = aktor_runner(AktorRunnerSetup::InApp {
        app: &app,
        on_close: AktorOnClose::Tell(Box::new(|_| closed.send(()).unwrap())),
    });

    drop(aktor_start_all(runner, async |_| {}));
    soon("the runner stayed open", runner_closed).await.unwrap();
}

#[tokio::test]
async fn panic_in_start_all_waits_for_the_close() {
    let app = test_app(Duration::from_secs(5));
    let (ended, mut end) = oneshot::channel();
    let runner = test_runner(&app);
    let started = tokio::spawn(aktor_start_all(
        runner,
        async move |runner: &AktorRunner| {
            let db = ends(|| {
                ended.send(()).unwrap();
                Ok(())
            });
            let _db = aktor_start(runner, db).await.unwrap();
            panic!("bad boot");
        },
    ));

    assert!(started.await.is_err_and(|error| error.is_panic()));
    end.try_recv().unwrap();
    assert!(!app.is_closed());
}
