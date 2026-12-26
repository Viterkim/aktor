use super::*;
use std::time::Duration;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn blocked_start() -> ErTest {
    macro_rules! leave {
        ($kind:expr) => {{
            let (enter, entered) = tokio::sync::oneshot::channel();
            let (release, blocked) = std::sync::mpsc::channel::<()>();
            let (observed, closing) = tokio::sync::oneshot::channel();
            let parent = support::runner_app().await;
            let actor = aktor::AktorNew {
                name: "blocked start".into(),
                kind: $kind,
                start: aktor::AktorStart::Ready(async move || {
                    enter.send(()).unwrap();
                    blocked.recv().unwrap();
                }),
                end: (),
            };

            let mut startup = Box::pin(aktor_runner(
                &parent,
                AktorRunnerSetup {
                    start: async |runner| runner.start(actor, ()).await,
                    on_close: AktorOnClose::Tell(Box::new(move |closed| {
                        observed.send(closed).unwrap()
                    })),
                    grace: AktorGrace::Own(Duration::from_millis(25)),
                },
            ));
            assert!(support::poll(&mut startup).is_pending());

            entered.await.unwrap();
            let (error, report) = tokio::time::timeout(Duration::from_secs(2), parent.close_now())
                .await?
                .unwrap_err();
            drop(startup);
            let (runner, _) = closing.await.er_test()?.unwrap_err();
            assert_eq!(runner.still_running, ["blocked start"]);
            assert_eq!(error.still_running, ["blocked start"], "{report}");
            drop(release);
        }};
    }

    leave!(AktorKind::TokioThread {
        stuck: AktorStuck::Leave
    });
    leave!(AktorKind::TokioTask {
        stuck: AktorStuck::Leave,
        runtime: tokio::runtime::Handle::current(),
    });

    Ok(())
}

#[cfg(feature = "local")]
#[cfg(feature = "std_thread")]
#[tokio::test]
async fn stopping() -> ErTest {
    async fn cancel(
        starting: impl Future,
        entered: Arc<Notify>,
        release: Arc<Notify>,
        finished: tokio::sync::oneshot::Receiver<AktorClosed>,
    ) {
        let mut starting = Box::pin(starting);
        assert!(support::poll(&mut starting).is_pending());
        entered.notified().await;
        drop(starting);
        tokio::time::timeout(Duration::from_secs(2), finished)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        release.notify_one();
    }

    let executor = tokio::task::LocalSet::new();

    executor
        .run_until(async {
            for driven in [false, true] {
                let entered = Arc::new(Notify::new());
                let release = Arc::new(Notify::new());
                let begin = entered.clone();
                let gate = release.clone();
                let cleaned = Rc::new(Cell::new(0));
                let end = cleaned.clone();
                let setup = async move || {
                    begin.notify_one();
                    gate.notified().await;
                    0_u32
                };

                let cleanup = async move |_: u32| {
                    end.set(end.get() + 1);
                };

                let (closed, finished) = tokio::sync::oneshot::channel();
                let on_close = move |result| closed.send(result).unwrap();
                if driven {
                    let actor = AktorNew {
                        name: "driven startup".into(),
                        kind: AktorKind::Local {
                            stuck: aktor::AktorStuck::Cancel,
                        },
                        start: aktor::AktorStart::Ready(setup),
                        end: cleanup,
                    };

                    let starting = aktor_main(AktorLocalMainSetup {
                        failure_ids: core::num::NonZeroU128::MIN,
                        on_failure: |(_, report)| std::eprintln!("{report}"),
                        clock: local::clock::Tokio,
                        spawn: |future| {
                            tokio::task::spawn_local(future);
                        },
                        start: async |app| app.start(actor, ()).await,
                        on_close,
                        grace: Duration::from_secs(5),
                    });

                    cancel(starting, entered, release, finished).await;
                } else {
                    let actor = AktorNew {
                        name: "spawned startup".into(),
                        kind: AktorKind::TokioLocal {
                            stuck: aktor::AktorStuck::Cancel,
                            executor: &executor,
                        },
                        start: aktor::AktorStart::Ready(setup),
                        end: cleanup,
                    };

                    let starting = aktor_main(AktorMainSetup {
                        start: async |app| app.start(actor, ()).await,
                        on_failure: Box::new(|(_, report)| eprintln!("{report}")),
                        on_close: Box::new(on_close),
                        grace: Duration::from_secs(5),
                        process: aktor::AktorProcess::KeepRunning,
                    });

                    cancel(starting, entered, release, finished).await;
                }

                assert_eq!(cleaned.get(), 0);
            }

            ErTest::Ok(())
        })
        .await?;

    Ok(())
}

#[cfg(feature = "local")]
#[tokio::test]
async fn local_rollback() -> ErTest {
    let executor = tokio::task::LocalSet::new();

    executor
        .run_until(async {
            let local_rollback = AktorNew {
                name: "local rollback".into(),
                kind: AktorKind::Local {
                    stuck: aktor::AktorStuck::Cancel,
                },
                start: aktor::AktorStart::Ready(async || ()),
                end: async |_: ()| Err(((), String::from("local rollback refused"))),
            };
            let local_setup_failure = AktorNew {
                name: "local setup failure".into(),
                kind: AktorKind::Local {
                    stuck: aktor::AktorStuck::Cancel,
                },
                start: aktor::AktorStart::Try(async || {
                    Err::<(), _>(((), String::from("local setup refused")))
                }),
                end: (),
            };

            let attempt = aktor_main(local_setup(
                local::clock::Tokio,
                Duration::from_secs(1),
                async |app| {
                    app.start(local_rollback, ()).await;
                    app.start(local_setup_failure, ()).await
                },
            ));
            let (_, report) = er_assert_err!(attempt.await);

            assert!(
                report.contains("local setup refused") && report.contains("local rollback refused"),
                "{report}"
            );
            ErTest::Ok(())
        })
        .await
}

#[tokio::test]
async fn panicking_start() -> ErTest {
    let app = support::runner_app().await;
    let actor = AktorNew {
        name: "bad settings".into(),
        kind: AktorKind::TokioTask {
            stuck: AktorStuck::Leave,
            runtime: tokio::runtime::Handle::current(),
        },
        start: AktorStart::Ready(async || -> () { panic!("initialization failed") }),
        end: (),
    };

    let attempt = aktor_runner(
        &app,
        runner_setup(Duration::from_secs(1), async |runner| {
            runner.start(actor, ()).await
        }),
    );
    let (error, report) = er_assert_err!(attempt.await);
    assert!(matches!(error, AktorStartError::Crashed));
    assert!(report.contains("initialization failed"), "{report}");

    assert!(app.closed().now_or_never().is_none());
    app.close_now().await.er_test()?;
    Ok(())
}

#[tokio::test]
async fn overlapping() -> ErTest {
    let entered_a = Arc::new(Notify::new());
    let entered_b = Arc::new(Notify::new());
    let release_a = Arc::new(Notify::new());
    let release_b = Arc::new(Notify::new());
    let beginning_a = entered_a.clone();
    let beginning_b = entered_b.clone();
    let gate_a = release_a.clone();
    let gate_b = release_b.clone();
    let main = aktor_main(main_setup(Duration::from_secs(1), async |_| {}))
        .await
        .er_test()?;

    let actor = aktor::AktorNew {
        name: "database".into(),
        kind: AktorKind::TokioTask {
            stuck: aktor::AktorStuck::Leave,
            runtime: tokio::runtime::Handle::current(),
        },
        start: aktor::AktorStart::Try(async move || {
            beginning_a.notify_one();
            gate_a.notified().await;
            Err::<(), _>(((), String::from("first initialization refused")))
        }),
        end: (),
    };

    let first = aktor_runner(
        &main,
        runner_setup(Duration::from_secs(1), async |runner| {
            runner.start(actor, ()).await
        }),
    );
    let actor = aktor::AktorNew {
        name: "database".into(),
        kind: AktorKind::TokioTask {
            stuck: aktor::AktorStuck::Leave,
            runtime: tokio::runtime::Handle::current(),
        },
        start: aktor::AktorStart::Ready(async move || {
            beginning_b.notify_one();
            gate_b.notified().await;
        }),
        end: (),
    };

    let second = aktor_runner(
        &main,
        runner_setup(Duration::from_secs(1), async |runner| {
            runner.start(actor, ()).await
        }),
    );
    let release = async {
        entered_a.notified().await;
        entered_b.notified().await;
        release_a.notify_one();
        release_b.notify_one();
    };
    let (first, second, _) = tokio::time::timeout(Duration::from_secs(2), async {
        tokio::join!(first, second, release)
    })
    .await
    .er_test()?;
    er_assert_err!(first);
    let second = second.er_test()?;
    second.close_now().await.er_test()?;
    assert!(futures_util::FutureExt::now_or_never(main.closed()).is_none());
    main.close_now().await.er_test()?;

    Ok(())
}

#[tokio::test]
async fn boxed_runner_start() -> ErTest {
    use core::{future::Future, pin::Pin};

    async fn open(name: &str) -> String {
        tokio::task::yield_now().await;
        name.to_owned()
    }

    #[derive(Er)]
    struct StartErr;
    async fn start(app: &AktorMain<()>, name: &String, limit: &usize) -> ErResult<(), StartErr> {
        let path = name.clone();
        let store = AktorNew {
            name: name.clone(),
            kind: AktorKind::TokioThread {
                stuck: AktorStuck::Leave,
            },
            start: AktorStart::Ready(async move || open(&path).await),
            end: (),
        }
        .capacity(*limit);
        let capacity = *limit;
        let files = AktorNew {
            name: format!("{name} files"),
            kind: AktorKind::TokioTask {
                stuck: AktorStuck::Leave,
                runtime: tokio::runtime::Handle::current(),
            },
            start: AktorStart::Opened(async move |_: Aktor<String>| AktorOpened {
                state: (),
                opened: capacity,
            }),
            end: (),
        }
        .capacity(capacity);
        let owner = support::thread_actor((), capacity);

        let runner = aktor_runner(
            app,
            runner_setup(Duration::from_secs(1), async |runner| {
                let store = runner.start(store, ()).await;
                runner.start(files, &store).await;
                runner.start(owner, ()).await;
            }),
        )
        .await
        .er(())?;

        runner.close_now().await.er(())?;
        Ok(())
    }

    let app = support::runner_app().await;
    let name = String::from("runner");
    let running: Pin<Box<dyn Future<Output = ErResult<(), StartErr>> + Send>> =
        Box::pin(start(&app, &name, &1));
    running.await?;

    app.close_now().await.er_test()?;
    Ok(())
}
