use super::*;
use std::time::Duration;

#[cfg(feature = "embassy_cross_core")]
#[tokio::test]
async fn cleanup_primary() -> ErTest {
    struct Hook;
    impl Drop for Hook {
        fn drop(&mut self) {
            panic!("hook drop died");
        }
    }

    tokio::task::LocalSet::new()
        .run_until(async {
            let hook = Hook;
            let (app, _) = aktor_start(AktorSetup {
                actors: AktorNew {
                    name: "cleanup".into(),
                    kind: AktorKind::EmbassyCrossCore,
                    start: AktorStart::Ready(async || 7_u32),
                    end: async |_: u32| -> Result<(), ((), String)> { panic!("cleanup died") },
                }
                .hooks(AktorHooks {
                    before_each: move |_: &mut u32, _: AktorOperation| {
                        std::hint::black_box(&hook);
                    },
                    after_each: (),
                    intervals: Vec::new(),
                }),
                grace: AktorLocalGrace {
                    duration: Duration::from_secs(1),
                    spawn: |future| {
                        tokio::task::spawn_local(future);
                    },
                },
                on_close: |_| {},
            })
            .await
            .er_test()?;

            let report = app.close_now().await.to_string();
            let (_, after_end) = report.split_once("cleanup died").er_test()?;
            assert!(after_end.contains("hook drop died"), "{report}");
            ErTest::Ok(())
        })
        .await
}

#[cfg(feature = "local")]
struct QueuedDrop;
#[cfg(feature = "local")]
impl Drop for QueuedDrop {
    fn drop(&mut self) {
        panic!("queued input drop died");
    }
}

#[cfg(feature = "local")]
#[tokio::test]
async fn queued_drop_primary() -> ErTest {
    let executor = tokio::task::LocalSet::new();
    executor
        .run_until(async {
            let cleaned = Rc::new(Cell::new(0));
            let cleanup = cleaned.clone();
            let (app, _) = aktor_start(AktorSetup {
                actors: AktorNew {
                    name: "queued drop".into(),
                    kind: AktorKind::TokioLocal {
                        executor: &executor,
                    },
                    start: aktor::AktorStart::Ready(async || 7_u32),
                    end: async move |_| cleanup.set(cleanup.get() + 1),
                },
                on_close: |_| {},
                grace: aktor::AktorGrace {
                    duration: Duration::from_secs(5),
                    process: aktor::AktorProcess::KeepRunning,
                },
            })
            .await
            .er_test()?;
            let operation = AktorOperation {
                name: "panic",
                caller: std::panic::Location::caller(),
            };

            AktorLocalRequest::new(
                &*app,
                operation,
                async |_: &mut u32, ()| panic!("operation died"),
                (),
            )
            .cast()
            .await;

            AktorLocalRequest::new(
                &*app,
                operation,
                async |_: &mut u32, _: QueuedDrop| {},
                QueuedDrop,
            )
            .cast()
            .await;

            let report = app.wait_until_closed().await.to_string();
            assert!(report.contains("operation died"), "{report}");
            assert_eq!(cleaned.get(), 1);
            ErTest::Ok(())
        })
        .await?;

    #[cfg(feature = "embassy_cross_core")]
    {
        #[aktor]
        async fn crash(_: &mut u32) {
            panic!("operation died");
        }
        #[aktor]
        async fn discard(_: &mut u32, _: QueuedDrop) {}

        executor
            .run_until(async {
                let (app, _) = aktor_start(AktorSetup {
                    actors: AktorNew {
                        name: "queued drop".into(),
                        kind: AktorKind::EmbassyCrossCore,
                        start: AktorStart::Ready(async || 7_u32),
                        end: (),
                    },
                    grace: AktorLocalGrace {
                        duration: Duration::from_secs(1),
                        spawn: |future| {
                            tokio::task::spawn_local(future);
                        },
                    },
                    on_close: |_| {},
                })
                .await
                .er_test()?;

                crash(&app).cast().await.er_test()?;
                discard(&app, QueuedDrop).cast().await.er_test()?;

                let report = app.wait_until_closed().await.to_string();
                let (_, after_call) = report.split_once("operation died").er_test()?;
                assert!(after_call.contains("queued input drop died"), "{report}");
                ErTest::Ok(())
            })
            .await?;
    }

    Ok(())
}

#[cfg(feature = "std_thread")]
#[tokio::test]
async fn data() -> ErTest {
    #[derive(Er)]
    struct CloseErr {
        value: u32,
    }

    let started = aktor_start(AktorSetup {
        actors: (
            AktorNew {
                name: "typed counter".into(),
                kind: AktorKind::TokioThread(AktorStuck::Kill),
                start: aktor::AktorStart::Ready(async || 17_u32),
                end: async |_: u32| Err(((), String::from("cleanup data"))),
            },
            AktorNew {
                name: "ordinary cleanup".into(),
                kind: AktorKind::StdThread(AktorStuck::Kill),
                start: aktor::AktorStart::Ready(async || 31_u32),
                end: async |value| -> Result<(), (CloseErr, String)> {
                    er_bail!(
                        CloseErr { value },
                        [
                            std::io::Error::other("flush failed"),
                            std::io::Error::other("journal failed"),
                        ],
                    )
                },
            },
        ),
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(1),
            process: aktor::AktorProcess::KeepRunning,
        },
    });
    let (started, _) = started.await.er_test()?;
    let report = started.close_now().await.to_string();
    assert!(report.contains("cleanup data"));
    assert!(report.contains("journal failed"));
    assert_eq!(report.matches("flush failed").count(), 1);

    let cleaned = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = cleaned.clone();
    let (opened, acquired) = tokio::sync::oneshot::channel();
    let attempt = aktor_start(AktorSetup {
        actors: (
            AktorNew {
                name: "ready".into(),
                kind: AktorKind::TokioThread(AktorStuck::Kill),
                start: aktor::AktorStart::Ready(async move || {
                    opened.send(()).unwrap();
                    0_u32
                }),
                end: async move |_: u32| {
                    counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    Err(((), String::from("rollback cleanup refused")))
                },
            },
            AktorNew {
                name: "failed".into(),
                kind: AktorKind::StdThread(AktorStuck::Kill),
                start: aktor::AktorStart::Try(async move || {
                    acquired.await.unwrap();
                    Err::<u32, _>(((), String::from("setup data")))
                }),
                end: (),
            },
        ),
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(5),
            process: aktor::AktorProcess::KeepRunning,
        },
    });
    let result = attempt.await;

    let (failure, printed) = er_assert_err!(result);
    assert_eq!(printed.matches("setup data").count(), 1);
    assert_eq!(printed.matches("rollback cleanup refused").count(), 1);
    assert!(matches!(failure, AktorStartError::Initializer { .. }));
    assert_eq!(cleaned.load(std::sync::atomic::Ordering::SeqCst), 1);

    Ok(())
}

#[cfg(feature = "local")]
#[tokio::test]
async fn diagnostic() -> ErTest {
    let executor = tokio::task::LocalSet::new();

    executor
        .run_until(async {
            for rollback in [true, false] {
                let actors = aktor_start(AktorSetup {
                    actors: (
                        AktorNew {
                            name: "cleanup only".into(),
                            kind: AktorKind::TokioLocal {
                                executor: &executor,
                            },
                            start: aktor::AktorStart::Ready(async || ()),
                            end: async |_: ()| Err(((), String::from("cleanup refused"))),
                        },
                        AktorNew {
                            name: "sibling".into(),
                            kind: AktorKind::TokioLocal {
                                executor: &executor,
                            },
                            start: aktor::AktorStart::Try(async move || {
                                if rollback {
                                    Err::<(), _>(((), String::from("setup refused")))
                                } else {
                                    Ok(())
                                }
                            }),
                            end: (),
                        },
                    ),
                    on_close: |_| {},
                    grace: aktor::AktorGrace {
                        duration: Duration::from_secs(5),
                        process: aktor::AktorProcess::KeepRunning,
                    },
                });

                let report = if rollback {
                    er_assert_err!(actors.await).1
                } else {
                    let (actors, _) = actors.await.er_test()?;
                    actors.close_now().await.to_string()
                };
                assert_eq!(report.matches("cleanup refused").count(), 1);
            }

            ErTest::Ok(())
        })
        .await?;

    let executor = Rc::new(tokio::task::LocalSet::new());
    executor
        .run_until(async {
            let spawn = executor.clone();
            let started = aktor_start(AktorSetup {
                actors: AktorNew {
                    name: "driven cleanup only".into(),
                    kind: AktorKind::Local::<local::clock::Tokio>(),
                    start: aktor::AktorStart::Ready(async || ()),
                    end: async |_| Err::<(), _>(((), String::from("cleanup refused"))),
                },
                on_close: |_| {},
                grace: AktorLocalGrace {
                    duration: Duration::from_secs(5),
                    spawn: move |future| {
                        spawn.spawn_local(future);
                    },
                },
            });
            let (started, _) = started.await.er_test()?;

            let report = started.close_now().await;
            assert_eq!(
                report.to_string().matches("cleanup refused").count(),
                1,
                "{report}"
            );

            ErTest::Ok(())
        })
        .await?;

    Ok(())
}

#[cfg(feature = "local")]
#[tokio::test]
async fn initialization() -> ErTest {
    let executor = tokio::task::LocalSet::new();

    executor
        .run_until(async {
            let cleaned = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let count = cleaned.clone();
            let attempt = aktor_start(AktorSetup {
                actors: (
                    AktorNew {
                        name: "ready sibling".into(),
                        kind: AktorKind::TokioLocal {
                            executor: &executor,
                        },
                        start: aktor::AktorStart::Ready(async || ()),
                        end: async move |_| {
                            tokio::task::yield_now().await;
                            count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        },
                    },
                    AktorNew {
                        name: "panicked setup".into(),
                        kind: AktorKind::TokioLocal {
                            executor: &executor,
                        },
                        start: aktor::AktorStart::Try(async || -> Result<(), ((), String)> {
                            panic!("local initialization sentinel")
                        }),
                        end: (),
                    },
                ),
                on_close: |_| {},
                grace: aktor::AktorGrace {
                    duration: Duration::from_secs(5),
                    process: aktor::AktorProcess::KeepRunning,
                },
            });
            let (failed, failed_report) = er_assert_err!(attempt.await);

            assert_eq!(cleaned.load(std::sync::atomic::Ordering::SeqCst), 1);
            assert_eq!(
                failed_report
                    .matches("local initialization sentinel")
                    .count(),
                1,
                "{failed_report}"
            );
            assert!(!failed_report.contains("before cleanup completed"));

            assert!(matches!(failed, AktorStartError::Failed));

            ErTest::Ok(())
        })
        .await?;

    Ok(())
}
