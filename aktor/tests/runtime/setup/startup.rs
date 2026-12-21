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
                    on_close: move |report| observed.send(report).unwrap(),
                    grace: Duration::from_millis(25),
                },
            ));
            assert!(support::poll(&mut startup).is_pending());

            entered.await.unwrap();
            let report = tokio::time::timeout(Duration::from_secs(2), parent.close_now()).await?;
            drop(startup);
            assert!(
                closing
                    .await
                    .er_test()?
                    .to_string()
                    .contains("left running")
            );
            assert!(
                report
                    .to_string()
                    .contains("left running at shutdown for blocked start")
            );
            drop(release);
        }};
    }

    leave!(AktorKind::TokioThread(AktorStuck::Leave));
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
        finished: tokio::sync::oneshot::Receiver<AktorShutdownReport>,
    ) {
        let mut starting = Box::pin(starting);
        assert!(support::poll(&mut starting).is_pending());
        entered.notified().await;
        drop(starting);
        assert!(
            !tokio::time::timeout(Duration::from_secs(2), finished)
                .await
                .unwrap()
                .unwrap()
                .failed()
        );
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
                    Ok::<_, (core::convert::Infallible, String)>(0_u32)
                };

                let cleanup = async move |_: u32| {
                    end.set(end.get() + 1);
                };

                let (closed, finished) = tokio::sync::oneshot::channel();
                let on_close = move |report| closed.send(report).unwrap();
                if driven {
                    let actor = AktorNew {
                        name: "driven startup".into(),
                        kind: AktorKind::Local,
                        start: aktor::AktorStart::Try(setup),
                        end: cleanup,
                    };

                    let starting = aktor_main(AktorLocalMainSetup {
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
                            executor: &executor,
                        },
                        start: aktor::AktorStart::Try(setup),
                        end: cleanup,
                    };

                    let starting = aktor_main(AktorMainSetup {
                        start: async |app| app.start(actor, ()).await,
                        on_close,
                        grace: aktor::AktorGrace {
                            duration: Duration::from_secs(5),
                            process: aktor::AktorProcess::KeepRunning,
                        },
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

#[tokio::test]
async fn existing() -> ErTest {
    let (counted, ended) = tokio::sync::oneshot::channel();
    let actor = AktorNew {
        name: "first".into(),
        kind: AktorKind::TokioThread(AktorStuck::Kill),
        start: aktor::AktorStart::Ready(async || 17_u32),
        end: (),
    };

    let started = aktor_main(AktorMainSetup {
        start: async |app| app.start(actor, ()).await,
        on_close: move |_| {
            counted.send(()).unwrap();
        },
        grace: aktor::AktorGrace {
            duration: Duration::from_millis(200),
            process: aktor::AktorProcess::KeepRunning,
        },
    })
    .await
    .er_test()?;
    let completion = started.wait_until_closed();

    let actor = aktor::AktorNew {
        name: "second".into(),
        kind: AktorKind::TokioTask {
            stuck: aktor::AktorStuck::Leave,
            runtime: tokio::runtime::Handle::current(),
        },
        start: aktor::AktorStart::Ready(async || 23_u32),
        end: (),
    };

    let second = aktor_runner(
        &started,
        runner_setup(Duration::from_secs(1), async |runner| {
            runner.start(actor, ()).await
        }),
    )
    .await
    .er_test()?;

    assert_eq!(user_count(&started).await, 17);
    assert_eq!(user_count(&second).await.er_test()?, 23);

    let report = started.close_now().await;

    assert!(!report.failed(), "{report}");

    assert_eq!(completion.await.to_string(), report.to_string());
    tokio::time::timeout(Duration::from_secs(1), ended)
        .await?
        .er_test()?;

    Ok(())
}

#[cfg(feature = "local")]
#[tokio::test]
async fn existing_local() -> ErTest {
    let executor = tokio::task::LocalSet::new();

    executor
        .run_until(async {
            let actor = AktorNew {
                name: "existing local counter".into(),
                kind: AktorKind::Local,
                start: aktor::AktorStart::Ready(async || 17_u32),
                end: (),
            };

            let group = aktor_main(local_setup(
                local::clock::Tokio,
                Duration::from_secs(1),
                async |app| app.start(actor, ()).await,
            ))
            .await
            .er_test()?;

            assert_eq!(user_count(&group).await, 17);

            let report = group.close_now().await;

            assert!(!report.failed(), "{report}");

            let cleaned = Rc::new(Cell::new(0));
            let counted = cleaned.clone();
            let local_rollback = AktorNew {
                name: "local rollback".into(),
                kind: AktorKind::Local,
                start: aktor::AktorStart::Ready(async || ()),
                end: async move |_: ()| {
                    counted.set(counted.get() + 1);
                    Err(((), String::from("local rollback refused")))
                },
            };
            let local_setup_failure = AktorNew {
                name: "local setup failure".into(),
                kind: AktorKind::Local,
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
            let (error, error_report) = er_assert_err!(attempt.await);

            assert_eq!(error_report.matches("local setup refused").count(), 1);
            assert_eq!(error_report.matches("local rollback refused").count(), 1);
            assert!(matches!(error, AktorStartError::Application(())));

            assert_eq!(cleaned.get(), 1);
            ErTest::Ok(())
        })
        .await?;

    Ok(())
}

#[tokio::test]
async fn origin() -> ErTest {
    #[aktor]
    async fn setup(_: &mut u32) {
        panic!("operation failed");
    }

    for mode in 0..3 {
        let runtime_failure = mode == 2;
        let (send, received) = tokio::sync::oneshot::channel();
        let actor = AktorNew {
            name: "running counter".into(),
            kind: AktorKind::TokioThread(AktorStuck::Kill),
            start: aktor::AktorStart::Ready(async || 0_u32),
            end: (),
        };

        let actors = aktor_main(AktorMainSetup {
            start: async |app| app.start(actor, ()).await,
            on_close: move |report| {
                send.send(report).unwrap();
            },
            grace: aktor::AktorGrace {
                duration: Duration::from_secs(5),
                process: aktor::AktorProcess::KeepRunning,
            },
        })
        .await
        .er_test()?;

        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let signal = entered.clone();
        let gate = release.clone();

        let parent = actors.clone();
        let opening = tokio::spawn(async move {
            let actor = aktor::AktorNew {
                name: "bad settings".into(),
                kind: AktorKind::TokioTask {
                    stuck: aktor::AktorStuck::Leave,
                    runtime: tokio::runtime::Handle::current(),
                },
                start: aktor::AktorStart::Try(async move || {
                    signal.notify_one();
                    gate.notified().await;

                    if mode == 1 {
                        panic!("initialization failed");
                    }

                    Err::<u32, _>(((), String::from("invalid settings")))
                }),
                end: (),
            };

            let attempt = aktor_runner(
                &parent,
                runner_setup(Duration::from_secs(1), async |runner| {
                    runner.start(actor, ()).await
                }),
            );
            let (error, text) = er_assert_err!(attempt.await);
            ErTest::Ok((error, text))
        });

        entered.notified().await;

        if runtime_failure {
            drop(setup(&actors).push());
        } else {
            release.notify_one();
        }

        let (reason, report) = tokio::time::timeout(Duration::from_secs(2), opening).await???;
        if runtime_failure {
            let notification = received.await.er_test()?;
            assert!(notification.failed());
            assert!(matches!(reason, AktorStartError::Failed), "{report}");
        } else {
            match mode {
                0 => assert!(matches!(reason, AktorStartError::Application(()))),
                1 => assert!(matches!(reason, AktorStartError::Failed)),
                _ => unreachable!(),
            }
            assert!(futures_util::FutureExt::now_or_never(actors.wait_until_closed()).is_none());
            let parent = actors.close_now().await;
            parent.into_result().er_test()?;
            assert!(report.contains(if mode == 1 {
                "initialization failed"
            } else {
                "invalid settings"
            }));
        }
    }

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
    let (failure, text) = er_assert_err!(first);
    assert!(matches!(failure, AktorStartError::Application(_)));
    assert_eq!(text.matches("first initialization refused").count(), 1);
    let second = second.er_test()?;
    second.close_now().await.into_result().er_test()?;
    assert!(futures_util::FutureExt::now_or_never(main.wait_until_closed()).is_none());
    main.close_now().await.into_result().er_test()?;

    Ok(())
}

#[tokio::test]
async fn definition_in_spawn() -> ErTest {
    let setup = support::thread_actor((), 1);

    tokio::spawn(async move {
        let app = aktor_main(main_setup(Duration::from_secs(1), async |app| {
            app.start(setup, ()).await
        }))
        .await
        .er_test()?;

        app.close_now().await.into_result().er_test()
    })
    .await?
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
            kind: AktorKind::TokioThread(AktorStuck::Leave),
            start: AktorStart::Try(async move || {
                let state = open(&path).await;
                Ok::<_, (core::convert::Infallible, String)>(state)
            }),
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
            start: AktorStart::TryOpened(move |store: Aktor<String>| async move {
                drop(store);
                Ok::<_, (core::convert::Infallible, String)>(AktorReady {
                    state: (),
                    ready: capacity,
                })
            }),
            end: (),
        }
        .capacity(capacity);
        let owner = support::thread_actor((), capacity);

        let runner = aktor_runner(
            app,
            runner_setup(Duration::from_secs(1), async |runner| -> Boot<_> {
                let store = runner.start(store, ()).await?;
                runner.start(files, &store).await?;
                runner.start(owner, ()).await;

                Ok(())
            }),
        )
        .await
        .er(())?;

        runner.close_now().await.into_result().er(())
    }

    let app = support::runner_app().await;
    let name = String::from("runner");
    let running: Pin<Box<dyn Future<Output = ErResult<(), StartErr>> + Send>> =
        Box::pin(start(&app, &name, &1));
    running.await?;

    app.close_now().await.into_result().er_test()
}
