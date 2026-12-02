use super::*;
use std::time::Duration;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn blocked_start() -> ErTest {
    macro_rules! leave {
        ($kind:expr) => {{
            let (enter, entered) = tokio::sync::oneshot::channel();
            let (release, blocked) = std::sync::mpsc::channel::<()>();
            let (observed, closing) = tokio::sync::oneshot::channel();
            let parent = crate::support::runner_app().await;
            let startup = aktor::aktor_run(
                &parent,
                aktor::AktorRunnerSetup {
                    actors: aktor::AktorNew {
                        name: "blocked start".into(),
                        kind: $kind,
                        start: aktor::AktorStart::Ready(async move || {
                            enter.send(()).unwrap();
                            blocked.recv().unwrap();
                        }),
                        end: (),
                        hooks: AktorHooks::NONE,
                        capacity: 1,
                    },
                    grace: Duration::from_millis(25),
                    on_close: move |report| observed.send(report).unwrap(),
                },
            );

            entered.await.unwrap();
            parent.close_now();
            let report =
                tokio::time::timeout(Duration::from_secs(2), parent.wait_until_closed()).await?;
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
                if driven {
                    cancel(
                        aktor_start(AktorSetup {
                            actors: AktorNew {
                                name: "driven startup".into(),
                                kind: AktorKind::Local::<local::clock::Tokio, _, _>(|future| {
                                    tokio::task::spawn_local(future);
                                    Ok::<_, ((), String)>(())
                                }),
                                start: aktor::AktorStart::Try(setup),
                                end: cleanup,
                                hooks: AktorHooks::NONE,
                                capacity: 32,
                            },
                            on_close: move |report| closed.send(report).unwrap(),
                            grace: Duration::from_secs(5),
                        }),
                        entered,
                        release,
                        finished,
                    )
                    .await;
                } else {
                    cancel(
                        aktor_start(AktorSetup {
                            actors: AktorNew {
                                name: "spawned startup".into(),
                                kind: AktorKind::TokioLocal(&executor),
                                start: aktor::AktorStart::Try(setup),
                                end: cleanup,
                                hooks: AktorHooks::NONE,
                                capacity: 32,
                            },
                            on_close: move |report| closed.send(report).unwrap(),
                            grace: aktor::AktorGrace {
                                duration: Duration::from_secs(5),
                                stuck: aktor::AktorGroupStuck::KeepRunning,
                            },
                        }),
                        entered,
                        release,
                        finished,
                    )
                    .await;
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
    let started = aktor_start(AktorSetup {
        actors: AktorNew {
            name: "first".into(),
            kind: AktorKind::TokioThread(AktorStuck::Kill),
            start: aktor::AktorStart::Ready(async || 17_u32),
            end: (),
            hooks: AktorHooks::NONE,
            capacity: 32,
        },
        on_close: move |_| {
            counted.send(()).unwrap();
        },
        grace: aktor::AktorGrace {
            duration: Duration::from_millis(200),
            stuck: aktor::AktorGroupStuck::KeepRunning,
        },
    });
    let (started, _) = started.await.er_test()?;
    let completion = started.wait_until_closed();

    let (second, _) = aktor::aktor_run(
        &started,
        aktor::AktorRunnerSetup {
            actors: aktor::AktorNew {
                name: "second".into(),
                kind: AktorKind::TokioTask {
                    stuck: aktor::AktorStuck::Leave,
                    runtime: tokio::runtime::Handle::current(),
                },
                start: aktor::AktorStart::Ready(async || 23_u32),
                end: (),
                hooks: AktorHooks::NONE,
                capacity: 32,
            },
            grace: Duration::from_secs(1),
            on_close: |_| {},
        },
    )
    .await
    .er_test()?;

    assert_eq!(user_count(&started).await, 17);
    assert_eq!(user_count(&second).await.er_test()?, 23);

    started.close_now();
    let report = started.wait_until_closed().await;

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
            let (group, _) = aktor_start(aktor::AktorSetup {
                actors: AktorNew {
                    name: "existing local counter".into(),
                    kind: AktorKind::Local::<local::clock::Tokio, _, _>(|future| {
                        tokio::task::spawn_local(future);
                        Ok::<_, ((), String)>(())
                    }),
                    start: aktor::AktorStart::Ready(async || 17_u32),
                    end: (),
                    hooks: AktorHooks::NONE,
                    capacity: 32,
                },
                grace: Duration::from_secs(1),
                on_close: |_| {},
            })
            .await
            .er_test()?;

            assert_eq!(user_count(&group).await, Ok(17));

            let closed = group.wait_until_closed();
            group.close_now();
            let report = closed.await;

            assert!(!report.failed(), "{report}");

            let cleaned = Rc::new(Cell::new(0));
            let counted = cleaned.clone();
            let attempt = aktor_start(aktor::AktorSetup {
                actors: (
                    AktorNew {
                        name: "local rollback".into(),
                        kind: AktorKind::Local::<local::clock::Tokio, _, _>(|future| {
                            tokio::task::spawn_local(future);
                            Ok::<_, ((), String)>(())
                        }),
                        start: aktor::AktorStart::Ready(async || ()),
                        end: async move |_: ()| {
                            counted.set(counted.get() + 1);
                            Err(((), String::from("local rollback refused")))
                        },
                        hooks: AktorHooks::NONE,
                        capacity: 32,
                    },
                    AktorNew {
                        name: "local setup failure".into(),
                        kind: AktorKind::Local::<local::clock::Tokio, _, _>(|future| {
                            tokio::task::spawn_local(future);
                            Ok::<_, ((), String)>(())
                        }),
                        start: aktor::AktorStart::Try(async || {
                            Err::<(), _>(((), String::from("local setup refused")))
                        }),
                        end: (),
                        hooks: AktorHooks::NONE,
                        capacity: 32,
                    },
                ),
                grace: Duration::from_secs(1),
                on_close: |_| {},
            });
            let (error, error_report) = er_assert_err!(attempt.await);

            assert_eq!(error_report.matches("local setup refused").count(), 1);
            assert_eq!(error_report.matches("local rollback refused").count(), 1);
            assert!(matches!(
                error,
                aktor::AktorStartError::Initializer {
                    error: AktorBranch::Second(()),
                    ..
                }
            ));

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
        let actors = aktor_start(AktorSetup {
            actors: AktorNew {
                name: "running counter".into(),
                kind: AktorKind::TokioThread(AktorStuck::Kill),
                start: aktor::AktorStart::Ready(async || 0_u32),
                end: (),
                hooks: AktorHooks::NONE,
                capacity: 32,
            },
            on_close: move |report| {
                send.send(report).unwrap();
            },
            grace: aktor::AktorGrace {
                duration: Duration::from_secs(5),
                stuck: aktor::AktorGroupStuck::KeepRunning,
            },
        });
        let (actors, _) = actors.await.er_test()?;

        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let signal = entered.clone();
        let gate = release.clone();

        let parent = actors.clone();
        let opening = tokio::spawn(async move {
            let attempt = aktor::aktor_run(
                &parent,
                aktor::AktorRunnerSetup {
                    actors: aktor::AktorNew {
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
                        hooks: AktorHooks::NONE,
                        capacity: 32,
                    },
                    grace: Duration::from_secs(1),
                    on_close: |_| {},
                },
            );
            let (error, text) = er_assert_err!(attempt.await);
            ErTest::Ok((error, text))
        });

        entered.notified().await;

        if runtime_failure {
            setup(&actors).cast().await;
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
                0 => assert!(matches!(reason, AktorStartError::Initializer { error: () })),
                1 => assert!(matches!(reason, AktorStartError::Failed)),
                _ => unreachable!(),
            }
            assert!(futures_util::FutureExt::now_or_never(actors.wait_until_closed()).is_none());
            actors.close_now();
            let parent = actors.wait_until_closed().await;
            assert!(!parent.failed());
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
    let (main, _) = aktor_start(AktorSetup {
        actors: (),
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(1),
            stuck: AktorGroupStuck::KeepRunning,
        },
    })
    .await
    .er_test()?;

    let first = aktor::aktor_run(
        &main,
        aktor::AktorRunnerSetup {
            actors: aktor::AktorNew {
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
                hooks: AktorHooks::NONE,
                capacity: 32,
            },
            grace: Duration::from_secs(1),
            on_close: |_| {},
        },
    );
    let second = aktor::aktor_run(
        &main,
        aktor::AktorRunnerSetup {
            actors: aktor::AktorNew {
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
                hooks: AktorHooks::NONE,
                capacity: 32,
            },
            grace: Duration::from_secs(1),
            on_close: |_| {},
        },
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
    assert!(matches!(failure, AktorStartError::Initializer { .. }));
    assert_eq!(text.matches("first initialization refused").count(), 1);
    let (second, _) = second.er_test()?;
    second.close_now();
    assert!(!second.wait_until_closed().await.failed());
    assert!(futures_util::FutureExt::now_or_never(main.wait_until_closed()).is_none());
    main.close_now();
    assert!(!main.wait_until_closed().await.failed());

    Ok(())
}

#[tokio::test]
async fn definition_in_spawn() -> ErTest {
    let setup = crate::support::thread_actor((), 1);

    tokio::spawn(async move {
        let (app, _) = aktor_start(AktorSetup {
            actors: setup,
            on_close: |_| {},
            grace: AktorGrace {
                duration: Duration::from_secs(1),
                stuck: AktorGroupStuck::KeepRunning,
            },
        })
        .await
        .er_test()?;

        app.close_now();
        app.wait_until_closed().await.into_result().er_test()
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

    async fn start(app: &AktorStarted<()>, name: &String, limit: &usize) -> ErTest {
        let path = name.clone();
        let store = AktorNew {
            name: name.clone(),
            kind: AktorKind::TokioThread(AktorStuck::Leave),
            start: AktorStart::Try(async move || {
                let state = open(&path).await;
                Ok::<_, (core::convert::Infallible, String)>(state)
            }),
            end: (),
            hooks: AktorHooks::NONE,
            capacity: *limit,
        };
        let capacity = *limit;
        let files = AktorNew {
            name: format!("{name} files"),
            kind: AktorKind::TokioTask {
                stuck: AktorStuck::Leave,
                runtime: tokio::runtime::Handle::current(),
            },
            start: AktorStart::TryOpened(move |store| async move {
                drop(store);
                Ok::<_, (core::convert::Infallible, String)>(((), capacity))
            }),
            end: (),
            hooks: AktorHooks::NONE,
            capacity,
        };
        let owner = crate::support::thread_actor((), capacity);

        let (runner, _) = aktor_run(
            app,
            AktorRunnerSetup {
                actors: (store, files, owner),
                on_close: |_| {},
                grace: Duration::from_secs(1),
            },
        )
        .await
        .er_test()?;

        runner.close_now();
        runner.wait_until_closed().await.into_result().er_test()
    }

    let app = crate::support::runner_app().await;
    let name = String::from("runner");
    let running: Pin<Box<dyn Future<Output = ErTest> + Send>> = Box::pin(start(&app, &name, &1));
    running.await?;

    app.close_now();
    app.wait_until_closed().await.into_result().er_test()
}
