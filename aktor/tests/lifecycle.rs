#[cfg(feature = "testing")]
#[path = "support/call.rs"]
mod closure;
pub mod support;

use aktor::*;
use er::*;
use std::{
    io,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering::SeqCst},
    },
    time::Duration,
};
use support::start;

fn empty() -> AktorMain {
    aktor_app(AktorAppSetup {
        on_failure: Box::new(|(_, report)| eprintln!("{report}")),
        on_close: Box::new(|_| {}),
        grace: AktorLimit::For(Duration::from_secs(5)),
        process: AktorProcess::KeepRunning,
    })
}

fn thread(name: &str, at_stop: AktorAtStop) -> AktorThreadSetup {
    AktorThreadSetup {
        name: name.into(),
        kind: AktorThreadKind::Std,
        stops: AktorStops::OnlyWithOwner,
        if_it_ends: AktorIfItEnds::OwnerGoesOn,
        at_stop,
    }
}

#[derive(Er)]
struct CloseErr;
fn close(_: u32) -> Result<(), (CloseErr, String)> {
    er_bail!(
        CloseErr,
        [
            io::Error::new(io::ErrorKind::WriteZero, "flush sentinel"),
            io::Error::new(io::ErrorKind::PermissionDenied, "journal sentinel"),
        ],
    )
}

#[tokio::test]
async fn end_report_keeps_nested_errors() -> ErTest {
    let actors = start(AktorNew {
        name: "tree".into(),
        kind: AktorKind::TokioThread,
        start: AktorStart::Ready(async || 31),
        end: close,
    })
    .await
    .unwrap();

    let report = actors.close_now().await.unwrap_err().1;

    assert!(report.contains("journal sentinel"), "{report}");

    Ok(())
}

#[tokio::test]
async fn dropped_save_still_runs() {
    let app = empty();
    let saved = Arc::new(AtomicBool::new(false));
    let save = saved.clone();

    drop(aktor_thread(
        &app,
        thread("save", AktorAtStop::MustFinish),
        move |_| save.store(true, SeqCst),
        |_| {},
    ));
    app.close_now().await.unwrap();
    assert!(saved.load(SeqCst));
}

#[tokio::test]
async fn end_skips_blocking_jobs() -> ErTest {
    let (entered, running) = tokio::sync::oneshot::channel();
    let (release, held) = std::sync::mpsc::channel::<()>();
    let (sent, remaining_tasks) = std::sync::mpsc::channel();
    let file = Arc::new(());
    let original = file.clone();
    let app = empty();
    let download = aktor_thread_async(
        &app,
        AktorThreadAsyncSetup {
            name: "download".into(),
            kind: AktorThreadAsyncKind::Tokio,
            stops: AktorStops::WhenDropped,
            if_it_ends: AktorIfItEnds::OwnerGoesOn,
            at_stop: AktorAtStop::CanBeCut,
        },
        async move |_| {
            for _ in 0..16 {
                let file = file.clone();
                tokio::spawn(async move {
                    let _file = file;
                    core::future::pending::<()>().await
                });
            }
            drop(file);

            let job = tokio::task::spawn_blocking(move || {
                entered.send(()).unwrap();
                let _ = held.recv();
            });
            let _ = job.await;
        },
        move |_| {
            sent.send(Arc::strong_count(&original) - 1).unwrap();
            drop(release);
        },
    );
    running.await?;

    assert_eq!(download.close_now().await, AktorGone::Yes);
    assert_eq!(remaining_tasks.recv()?, 0);
    Ok(())
}

#[tokio::test]
async fn result_waits_for_its_thread() {
    static CLOSED: AtomicBool = AtomicBool::new(false);
    struct Driver;
    impl Drop for Driver {
        fn drop(&mut self) {
            std::thread::sleep(Duration::from_millis(50));
            CLOSED.store(true, SeqCst);
        }
    }
    thread_local!(static DRIVER: Driver = const { Driver });

    let window = aktor_thread(
        &empty(),
        thread("window", AktorAtStop::MustFinish),
        |_| DRIVER.with(|_| ()),
        AktorReturn,
    );

    drop(window.answer.await);
    assert!(CLOSED.load(SeqCst));
}

#[cfg(feature = "macros")]
#[tokio::test]
async fn save_during_end() -> ErTest {
    #[aktor]
    async fn insert(rows: &mut u32) {
        tokio::time::sleep(Duration::from_millis(5)).await;
        *rows += 1;
    }

    let (saved, rows) = tokio::sync::oneshot::channel();
    let (send_app, owner) = std::sync::mpsc::channel::<AktorMain<Aktor<u32>>>();
    let app = aktor_main(AktorMainSetup {
        start: async |app| {
            let database = AktorNew {
                name: "database".into(),
                kind: AktorKind::TokioThread,
                start: AktorStart::Ready(async || 0),
                end: |rows| saved.send(rows).unwrap(),
            };
            let database = app.start(database, ()).await;
            let writer = AktorNew {
                name: "writer".into(),
                kind: AktorKind::TokioThread,
                start: AktorStart::Ready(async |database: Aktor<u32>| database),
                end: move |database: Aktor<u32>| {
                    aktor_thread_async(
                        &owner.recv().unwrap(),
                        AktorThreadAsyncSetup {
                            name: "save".into(),
                            kind: AktorThreadAsyncKind::Tokio,
                            stops: AktorStops::OnlyWithOwner,
                            if_it_ends: AktorIfItEnds::OwnerGoesOn,
                            at_stop: AktorAtStop::MustFinish,
                        },
                        async move |_| {
                            for _ in 0..5 {
                                insert(&database).await;
                            }
                        },
                        |_| {},
                    );
                },
            };
            app.start(writer, &database).await;
            database
        },
        on_failure: Box::new(|(_, report)| eprintln!("{report}")),
        on_close: Box::new(|_| {}),
        grace: AktorLimit::For(Duration::from_secs(5)),
        process: AktorProcess::KeepRunning,
    })
    .await
    .unwrap();

    send_app.send(app.clone()).unwrap();
    app.close_now().await.er_test()?;
    assert_eq!(rows.await?, 5);
    Ok(())
}

#[tokio::test]
async fn unhandled_failures_reach_app() -> ErTest {
    fn export(_: AktorStopping) -> io::Result<()> {
        Err(io::Error::other("disk full"))
    }

    let (report, failures) = std::sync::mpsc::channel();
    let app = aktor_app(AktorAppSetup {
        on_failure: Box::new(move |(failure, _)| report.send(failure.name).unwrap()),
        on_close: Box::new(|_| {}),
        grace: AktorLimit::For(Duration::from_secs(5)),
        process: AktorProcess::KeepRunning,
    });

    let setup = |name| thread(name, AktorAtStop::MustFinish);
    drop(aktor_thread(&app, setup("untaken"), export, AktorReturn));
    assert_eq!(failures.recv()?, "untaken");

    aktor_thread(&app, setup("to app"), export, AktorToApp);
    assert_eq!(failures.recv()?, "to app");

    let awaited = aktor_thread(&app, setup("awaited"), export, AktorReturn);
    drop(awaited.answer.await);
    let callback = aktor_thread(&app, setup("callback"), export, |_| {});
    callback.wait_until_closed().await;

    app.close_now().await.er_test()?;
    assert!(failures.try_recv().is_err());
    Ok(())
}

#[derive(Er)]
struct ExportErr;
async fn export(app: &AktorMain) -> ErResult<(), ExportErr> {
    let setup = thread("export", AktorAtStop::MustFinish);
    let body = |_| Err::<(), _>(io::Error::other("disk full"));
    let export = aktor_thread(app, setup, body, AktorReturn);

    export.answer.await.er(())
}

#[tokio::test]
async fn result_keeps_the_report() {
    let report = export(&empty()).await.er_report().unwrap_err();
    assert!(report.contains("disk full"), "{report}");
}

#[tokio::test]
async fn close_releases_failure_callback() -> ErTest {
    let owner = Arc::new(std::sync::OnceLock::new());
    let held = owner.clone();
    let app = aktor_app(AktorAppSetup {
        on_failure: Box::new(move |_| assert!(held.get().is_some())),
        on_close: Box::new(|_| {}),
        grace: AktorLimit::For(Duration::from_secs(5)),
        process: AktorProcess::KeepRunning,
    });
    owner.set(app.clone()).unwrap();

    app.close_now().await.er_test()?;
    assert_eq!(Arc::strong_count(&owner), 1);
    Ok(())
}

#[tokio::test]
async fn app_reports_stuck_runner_thread() {
    let app = aktor_app(AktorAppSetup {
        on_failure: Box::new(|(_, report)| eprintln!("{report}")),
        on_close: Box::new(|_| {}),
        grace: AktorLimit::For(Duration::ZERO),
        process: AktorProcess::KeepRunning,
    });
    let window = aktor_empty_runner(&app, AktorOnClose::Return);
    let (entered, running) = tokio::sync::oneshot::channel();
    let (release, hangs) = std::sync::mpsc::channel::<()>();
    let body = move |_| {
        entered.send(()).unwrap();
        let _ = hangs.recv();
    };
    let setup = thread("graphics", AktorAtStop::MustFinish);
    let _graphics = aktor_thread(&window, setup, body, |_| {});
    running.await.unwrap();
    drop(window.close_now().await);

    let (error, report) = app.close_now().await.unwrap_err();
    drop(release);
    assert_eq!(error.still_running, ["graphics"], "{report}");
}

#[tokio::test]
async fn owner_exit_policy() {
    for (if_it_ends, failed) in [
        (AktorIfItEnds::OwnerCloses, false),
        (AktorIfItEnds::OwnerFails, true),
    ] {
        let app = empty();
        let setup = AktorThreadSetup {
            if_it_ends,
            ..thread("engine", AktorAtStop::CanBeCut)
        };
        aktor_thread(&app, setup, |_| {}, |_| {});

        let closed = app.closed().await;
        assert_eq!(closed.is_err(), failed, "{closed:?}");
    }
}

#[tokio::test]
async fn endless_grace() {
    let app = aktor_main(AktorMainSetup {
        start: async |app| {
            let slow = AktorNew {
                name: "slow".into(),
                kind: AktorKind::TokioThread,
                start: AktorStart::Ready(async || ()),
                end: async |()| tokio::time::sleep(Duration::from_millis(20)).await,
            };
            app.start(slow, ()).await
        },
        on_failure: Box::new(|(_, report)| eprintln!("{report}")),
        on_close: Box::new(|_| {}),
        grace: AktorLimit::Wait,
        process: AktorProcess::KeepRunning,
    })
    .await
    .unwrap();

    app.close_now().await.unwrap();
}

#[tokio::test]
async fn end_after_on_stop() {
    let (called, callback) = std::sync::mpsc::channel();
    let (ended, order) = std::sync::mpsc::channel();
    let app = start(AktorNew {
        name: "device".into(),
        kind: AktorKind::TokioThread,
        start: AktorStart::Ready(async move || {
            aktor_stopping().on_stop(move || {
                std::thread::sleep(Duration::from_millis(50));
                called.send(()).unwrap();
            })
        }),
        end: move |_| ended.send(callback.try_recv()).unwrap(),
    })
    .await
    .unwrap();

    app.close_now().await.unwrap();
    assert_eq!(order.try_recv(), Ok(Ok(())));
}

#[cfg(feature = "testing")]
#[tokio::test]
async fn startup_during_shutdown() -> ErTest {
    use tokio::sync::Notify;

    let started = start(AktorNew {
        name: "running".into(),
        kind: AktorKind::TokioThread,
        start: AktorStart::Ready(async || ()),
        end: (),
    })
    .await
    .unwrap();
    let entered = Arc::new(Notify::new());
    let begin = entered.clone();
    let spawning = aktor_runner(
        &started,
        AktorRunnerSetup {
            start: async |runner| {
                runner
                    .start(
                        AktorNew {
                            name: "starting".into(),
                            kind: AktorKind::TokioTask {
                                runtime: tokio::runtime::Handle::current(),
                            },
                            start: AktorStart::Ready(async move || {
                                begin.notify_one();
                                core::future::pending::<()>().await
                            }),
                            end: (),
                        },
                        (),
                    )
                    .await
            },
            on_close: AktorOnClose::ToApp,
        },
    );
    let mut startup = Box::pin(spawning);

    tokio::select! {
        _ = &mut startup => panic!("startup escaped its gate"),
        _ = entered.notified() => {},
    }

    drop(closure::call(&started, async |_| panic!("primary operation sentinel")).push());
    let (error, _) = er_assert_err!(startup.await);
    assert!(matches!(error, AktorStartError::Stopped));

    Ok(())
}

#[test]
fn owned_waits_are_sync() {
    fn sync<T: Sync>() {}

    sync::<AktorClosing>();
    sync::<AktorAnswer<u32>>();
}

#[tokio::test]
async fn dropping_handle_keeps_app_running() {
    let app = empty();
    let setup = AktorThreadSetup {
        stops: AktorStops::WhenDropped,
        if_it_ends: AktorIfItEnds::OwnerFails,
        ..thread("recorder", AktorAtStop::CanBeCut)
    };
    let recorder = aktor_thread(
        &app,
        setup,
        |_| while aktor_sleep(Duration::MAX) {},
        AktorReturn,
    );
    drop(recorder.handle);
    let _ = recorder.answer.await;

    assert!(!app.is_closed());
}

#[tokio::test]
async fn blocking_keeps_your_error() {
    let load = aktor_blocking(&empty(), "load", AktorAtStop::CantStop, || {
        Err::<u8, _>((85, String::from("no zips")))
    });
    let failed = Err((AktorWentError::Failed(85), "no zips".into()));
    assert_eq!(load.await, failed);
}

#[tokio::test]
async fn quitting_leaves_a_load() {
    for at_stop in [
        AktorAtStop::CanBeCut,
        AktorAtStop::MustStart,
        AktorAtStop::CantStop,
    ] {
        let app = empty();
        let (release, hold) = std::sync::mpsc::channel::<()>();
        let (entered, running) = tokio::sync::oneshot::channel();
        let load = aktor_blocking(&app, "load", at_stop, move || {
            let _ = entered.send(());
            AktorDone(hold.recv().is_ok())
        });

        running.await.unwrap();
        app.close_now().await.unwrap();
        assert!(matches!(load.await, Err((AktorWentError::StillRunning, _))));
        drop(release);
    }
}

#[tokio::test]
async fn quitting_starts_a_must_start() {
    let app = empty();
    let (entered, running) = tokio::sync::oneshot::channel();
    drop(aktor_blocking(&app, "load", AktorAtStop::MustStart, || {
        entered.send(()).unwrap();
    }));

    app.close_now().await.unwrap();
    running.await.unwrap();
}
