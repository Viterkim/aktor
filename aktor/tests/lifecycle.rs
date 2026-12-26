#[cfg(feature = "testing")]
#[path = "support/call.rs"]
mod closure;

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

async fn start<S>(actor: impl AktorDefinition<Aktor<S>>) -> AktorMain<Aktor<S>> {
    aktor_main(AktorMainSetup {
        start: async |app| app.start(actor, ()).await,
        on_failure: Box::new(|(_, report)| eprintln!("{report}")),
        on_close: Box::new(|_| {}),
        grace: Duration::from_secs(5),
        process: AktorProcess::KeepRunning,
    })
    .await
    .unwrap()
}

fn empty() -> AktorMain {
    aktor_app(AktorAppSetup {
        on_failure: Box::new(|(_, report)| eprintln!("{report}")),
        on_close: Box::new(|_| {}),
        grace: Duration::from_secs(5),
        process: AktorProcess::KeepRunning,
    })
}

fn thread(name: &str, at_stop: AktorAtStop) -> AktorThreadSetup {
    AktorThreadSetup {
        name: name.into(),
        kind: AktorThreadKind::Std,
        life: AktorLife::UntilDone,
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
async fn direct() -> ErTest {
    let actors = start(AktorNew {
        name: "tree".into(),
        kind: AktorKind::TokioThread {
            stuck: AktorStuck::Cancel,
        },
        start: AktorStart::Ready(async || 31),
        end: close,
    })
    .await;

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
async fn end_waits_for_tasks_and_no_blocking_job() -> ErTest {
    let (entered, running) = tokio::sync::oneshot::channel();
    let (release, held) = std::sync::mpsc::channel::<()>();
    let (sent, left) = std::sync::mpsc::channel();
    let file = Arc::new(());
    let ours = file.clone();
    let app = empty();
    let download = aktor_thread_async(
        &app,
        AktorThreadAsyncSetup {
            name: "download".into(),
            kind: AktorThreadAsyncKind::Tokio,
            life: AktorLife::UntilDropped,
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
            sent.send(Arc::strong_count(&ours) - 1).unwrap();
            drop(release);
        },
    );
    running.await?;

    assert_eq!(download.close_now().await, AktorGone::Yes);
    assert_eq!(left.recv()?, 0);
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
        |_| {},
    );

    window.result().await;
    assert!(CLOSED.load(SeqCst));
}

#[cfg(feature = "macros")]
#[tokio::test]
async fn save_from_an_end_reaches_the_database() -> ErTest {
    #[aktor]
    async fn insert(rows: &mut u32) {
        tokio::time::sleep(Duration::from_millis(5)).await;
        *rows += 1;
    }

    let (saved, rows) = tokio::sync::oneshot::channel();
    let (give, own) = std::sync::mpsc::channel::<AktorMain<Aktor<u32>>>();
    let app = aktor_main(AktorMainSetup {
        start: async |app| {
            let kind = AktorKind::TokioThread {
                stuck: AktorStuck::Cancel,
            };
            let database = AktorNew {
                name: "database".into(),
                kind,
                start: AktorStart::Ready(async || 0),
                end: |rows| saved.send(rows).unwrap(),
            };
            let database = app.start(database, ()).await;
            let writer = AktorNew {
                name: "writer".into(),
                kind,
                start: AktorStart::Ready(async |database: Aktor<u32>| database),
                end: move |database: Aktor<u32>| {
                    aktor_thread_async(
                        &own.recv().unwrap(),
                        AktorThreadAsyncSetup {
                            name: "save".into(),
                            kind: AktorThreadAsyncKind::Tokio,
                            life: AktorLife::UntilDone,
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
        grace: Duration::from_secs(5),
        process: AktorProcess::KeepRunning,
    })
    .await
    .unwrap();

    give.send(app.clone()).unwrap();
    app.close_now().await.er_test()?;
    assert_eq!(rows.await?, 5);
    Ok(())
}

#[tokio::test]
async fn app_hears_what_nobody_took() -> ErTest {
    fn export(_: AktorStopping) -> io::Result<()> {
        Err(io::Error::other("disk full"))
    }

    let (tell, told) = std::sync::mpsc::channel();
    let app = aktor_app(AktorAppSetup {
        on_failure: Box::new(move |(failure, _)| tell.send(failure.name).unwrap()),
        on_close: Box::new(|_| {}),
        grace: Duration::from_secs(5),
        process: AktorProcess::KeepRunning,
    });

    let setup = |name| thread(name, AktorAtStop::MustFinish);
    drop(aktor_thread(&app, setup("untaken"), export, |went| went));
    assert_eq!(told.recv()?, "untaken");
    drop(aktor_thread(&app, setup("result"), export, |went| {
        went.into_result()
    }));
    assert_eq!(told.recv()?, "result");

    let asked = aktor_thread(&app, setup("asked"), export, |went| went);
    drop(asked.result().await);
    let yours = aktor_thread(&app, setup("yours"), export, |_| {});
    yours.wait_until_closed().await;

    app.close_now().await.er_test()?;
    assert!(told.try_recv().is_err());
    Ok(())
}

#[derive(Er)]
struct ExportErr;
async fn export(app: &AktorMain) -> ErResult<Option<()>, ExportErr> {
    let setup = thread("export", AktorAtStop::MustFinish);
    let body = |_| Err::<(), _>(io::Error::other("disk full"));
    let export = aktor_thread(app, setup, body, |went| went);

    export.result().await.into_result().er(())
}

#[tokio::test]
async fn result_keeps_the_report() {
    let report = export(&empty()).await.er_report().unwrap_err();
    assert!(report.contains("disk full"), "{report}");
}

#[tokio::test]
async fn closed_app_lets_go_of_on_failure() -> ErTest {
    let desk = Arc::new(std::sync::OnceLock::new());
    let held = desk.clone();
    let app = aktor_app(AktorAppSetup {
        on_failure: Box::new(move |_| assert!(held.get().is_some())),
        on_close: Box::new(|_| {}),
        grace: Duration::from_secs(5),
        process: AktorProcess::KeepRunning,
    });
    desk.set(app.clone()).unwrap();

    app.close_now().await.er_test()?;
    assert_eq!(Arc::strong_count(&desk), 1);
    Ok(())
}

#[tokio::test]
async fn app_names_what_hangs_in_a_closed_runner() {
    let app = empty();
    let window = aktor_empty_runner(
        &app,
        AktorEmptyRunnerSetup {
            on_close: AktorOnClose::ToApp,
            grace: AktorGrace::Own(Duration::from_millis(50)),
        },
    );
    let (release, hangs) = std::sync::mpsc::channel::<()>();
    let body = move |_| {
        let _ = hangs.recv();
    };
    let setup = thread("graphics", AktorAtStop::MustFinish);
    let _graphics = aktor_thread(&window, setup, body, |_| {});
    drop(window.close_now().await);

    let (error, report) = app.close_now().await.unwrap_err();
    drop(release);
    assert_eq!(error.still_running, ["graphics"], "{report}");
}

#[tokio::test]
async fn app_closes_with_what_it_needs() {
    for (life, failed) in [
        (AktorLife::EndsOwner, false),
        (AktorLife::OwnerNeedsIt, true),
    ] {
        let app = empty();
        let setup = AktorThreadSetup {
            life,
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
                kind: AktorKind::TokioThread {
                    stuck: AktorStuck::Cancel,
                },
                start: AktorStart::Ready(async || ()),
                end: async |()| tokio::time::sleep(Duration::from_millis(20)).await,
            };
            app.start(slow, ()).await
        },
        on_failure: Box::new(|(_, report)| eprintln!("{report}")),
        on_close: Box::new(|_| {}),
        grace: Duration::MAX,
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
        kind: AktorKind::TokioThread {
            stuck: AktorStuck::Cancel,
        },
        start: AktorStart::Ready(async move || {
            aktor_stopping().on_stop(move || {
                std::thread::sleep(Duration::from_millis(50));
                called.send(()).unwrap();
            })
        }),
        end: move |_| ended.send(callback.try_recv()).unwrap(),
    })
    .await;

    app.close_now().await.unwrap();
    assert_eq!(order.try_recv(), Ok(Ok(())));
}

#[cfg(feature = "testing")]
#[tokio::test]
async fn startup_during_shutdown() -> ErTest {
    use tokio::sync::Notify;

    let started = start(AktorNew {
        name: "running".into(),
        kind: AktorKind::TokioThread {
            stuck: AktorStuck::Cancel,
        },
        start: AktorStart::Ready(async || ()),
        end: (),
    })
    .await;
    let entered = Arc::new(Notify::new());
    let begin = entered.clone();
    let spawning = aktor::aktor_runner(
        &started,
        aktor::AktorRunnerSetup {
            start: async |runner| {
                runner
                    .start(
                        aktor::AktorNew {
                            name: "starting".into(),
                            kind: AktorKind::TokioTask {
                                stuck: aktor::AktorStuck::Leave,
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
            grace: AktorGrace::Own(Duration::from_secs(1)),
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
    assert!(matches!(error, aktor::AktorStartError::Stopped));

    Ok(())
}

#[test]
fn owned_waits_are_sync() {
    fn sync<T: Sync>() {}

    sync::<AktorClosing>();
    sync::<AktorWorkReply<u32>>();
}
