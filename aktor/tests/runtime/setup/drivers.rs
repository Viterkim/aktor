use super::*;
use std::time::Duration;

#[tokio::test]
async fn custom() -> ErTest {
    struct RunnerDrop(bool);
    impl Drop for RunnerDrop {
        fn drop(&mut self) {
            if self.0 {
                panic!("pending runner drop died");
            }
        }
    }

    let executor = Rc::new(tokio::task::LocalSet::new());

    executor
        .run_until(async {
            for mode in 0..4 {
                let spawn = executor.clone();
                let entered = Arc::new(Notify::new());
                let signal = entered.clone();
                let held = RunnerDrop(mode == 3);
                let ended = Rc::new(Cell::new(None));
                let end = ended.clone();
                let cleanup_calls = Rc::new(Cell::new(0));
                let count = cleanup_calls.clone();
                let before = Rc::new(Cell::new(0));
                let log = before.clone();
                let actors = aktor_start(AktorSetup {
                    actors: AktorNew {
                        name: "custom counter".into(),
                        kind: AktorKind::Custom(
                            local::clock::Tokio,
                            async move |mut runner: AktorInbox<'_, Counter>| {
                                let _keep = &held;

                                if mode == 2 {
                                    signal.notified().await;
                                    return;
                                }

                                if mode == 3 {
                                    signal.notify_one();
                                    core::future::pending::<()>().await;
                                }

                                while let Some(call) = runner.next().await {
                                    if mode == 1 {
                                        drop(call);
                                    } else {
                                        call.run().await;
                                    }
                                }
                            },
                        ),
                        start: aktor::AktorStart::Ready(async || Counter(Rc::new(Cell::new(0)))),
                        end: async move |state: Counter| {
                            count.set(count.get() + 1);
                            end.set(Some(state.0.get()));
                        },
                    }
                    .hooks(AktorHooks {
                        intervals: vec![],
                        before_each: move |_: &mut Counter, _: AktorOperation| {
                            log.set(log.get() + 1);
                        },
                        after_each: (),
                    }),
                    on_close: |_| {},
                    grace: AktorLocalGrace {
                        duration: if mode == 3 {
                            Duration::from_millis(100)
                        } else {
                            Duration::from_secs(5)
                        },
                        spawn: move |future| {
                            spawn.spawn_local(future);
                        },
                    },
                });
                let (actors, _) = actors.await.er_test()?;

                if mode == 3 {
                    entered.notified().await;

                    let report = actors.close_now().await;

                    assert!(ended.get().is_none());
                    let text = report.to_string();
                    assert_eq!(
                        text.matches("pending runner drop died").count(),
                        1,
                        "{text}"
                    );
                } else if mode == 2 {
                    entered.notify_one();

                    let report = actors.wait_until_closed().await;

                    assert!(report.failed(), "{report}");
                    assert_eq!(ended.get(), Some(0));
                    assert!(
                        report
                            .to_string()
                            .contains("runner stopped before draining its calls")
                    );
                } else if mode == 1 {
                    drop(add(&actors, 3).send().await);
                    let report =
                        tokio::time::timeout(Duration::from_secs(5), actors.wait_until_closed())
                            .await
                            .expect("discarded call left the custom runner alive");

                    assert!(report.failed(), "{report}");
                    assert_eq!(ended.get(), Some(0));
                    assert!(
                        report
                            .to_string()
                            .contains("runner dropped a call without running it")
                    );
                } else {
                    assert_eq!(add(&actors, 0).await, Err("give me something"));
                    assert_eq!(add(&actors, 3).await, Ok(3));

                    let (input, mut output) = add::latest(&actors);

                    input.send(4);

                    let report = actors.close_now().await;

                    assert!(!report.failed(), "{report}");
                    assert_eq!(ended.get(), Some(7));
                    assert_eq!(before.get(), 3);
                    assert_eq!(output.next().await, Some(Ok(7)));
                    assert!(output.next().await.is_none());
                    drop(input);
                }

                assert_eq!(cleanup_calls.get(), i32::from(mode != 3));
            }

            ErTest::Ok(())
        })
        .await?;

    Ok(())
}

#[tokio::test]
async fn local_panic() -> ErTest {
    let executor = Rc::new(tokio::task::LocalSet::new());

    executor
        .run_until(async {
            for phase in 0..4 {
                for cleanup_failure in 0..3 {
                    let name = match phase {
                        0 => "operation died",
                        1 => "before died",
                        2 => "after died",
                        _ => "custom died",
                    };
                    let spawn = executor.clone();
                    let cleaned = Rc::new(Cell::new(0));
                    let cleanup = cleaned.clone();
                    let (app, _) = aktor_start(AktorSetup {
                        actors: AktorNew {
                            name: "local panic".into(),
                            kind: AktorKind::Custom(
                                local::clock::Tokio,
                                async move |mut runner: AktorInbox<'_, u32>| {
                                    // Dying before a call would fail the start instead.
                                    if phase == 3 {
                                        drop(runner.next().await);
                                        panic!("custom died");
                                    }

                                    local::serve(runner).await
                                },
                            ),
                            start: aktor::AktorStart::Ready(async || 7_u32),
                            end: async move |_: u32| {
                                cleanup.set(cleanup.get() + 1);

                                match cleanup_failure {
                                    1 => Err(((), String::from("cleanup refused"))),
                                    2 => panic!("cleanup died"),
                                    _ => Ok(()),
                                }
                            },
                        }
                        .hooks(AktorHooks {
                            intervals: vec![],
                            before_each: move |_: &mut u32, _: AktorOperation| {
                                if phase == 1 {
                                    panic!("before died");
                                }
                            },
                            after_each: move |_: &mut u32, _: AktorOperation| {
                                if phase == 2 {
                                    panic!("after died");
                                }
                            },
                        }),
                        on_close: |_| {},
                        grace: AktorLocalGrace {
                            duration: Duration::from_secs(1),
                            spawn: move |future| {
                                spawn.spawn_local(future);
                            },
                        },
                    })
                    .await
                    .er_test()?;

                    AktorLocalRequest::new(
                        &*app,
                        AktorOperation {
                            name: "panic",
                            caller: std::panic::Location::caller(),
                        },
                        async move |_: &mut u32, ()| {
                            if phase == 0 {
                                panic!("operation died");
                            }
                        },
                        (),
                    )
                    .cast()
                    .await;

                    let report = app.wait_until_closed().await.to_string();
                    assert!(report.contains(name), "{report}");
                    assert_eq!(cleaned.get(), 1);
                    match cleanup_failure {
                        1 => assert!(report.contains("cleanup refused"), "{report}"),
                        2 => assert!(report.contains("cleanup died"), "{report}"),
                        _ => {}
                    }
                }
            }

            ErTest::Ok(())
        })
        .await
}

#[cfg(feature = "embassy_cross_core")]
#[tokio::test]
async fn cross_core_panic() -> ErTest {
    #[aktor]
    async fn crash(_: &mut u32) {
        panic!("cross core died");
    }

    tokio::task::LocalSet::new()
        .run_until(async {
            for cleanup_failure in 0..3 {
                let cleaned = Rc::new(Cell::new(0));
                let cleanup = cleaned.clone();
                let (app, _) = aktor_start(AktorSetup {
                    actors: AktorNew {
                        name: "panicking actor".into(),
                        kind: AktorKind::EmbassyCrossCore,
                        start: AktorStart::Ready(async || 7_u32),
                        end: async move |_: u32| {
                            cleanup.set(cleanup.get() + 1);
                            match cleanup_failure {
                                1 => Err(((), String::from("cleanup refused"))),
                                2 => panic!("cleanup died"),
                                _ => Ok(()),
                            }
                        },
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
                let report = app.wait_until_closed().await.to_string();
                assert!(report.contains("cross core died"), "{report}");
                assert_eq!(cleaned.get(), 1);
                match cleanup_failure {
                    1 => assert!(report.contains("cleanup refused"), "{report}"),
                    2 => assert!(report.contains("cleanup died"), "{report}"),
                    _ => {}
                }
            }

            ErTest::Ok(())
        })
        .await
}

#[tokio::test]
async fn local() -> ErTest {
    let executor = tokio::task::LocalSet::new();
    let count = Rc::new(Cell::new(0));
    let before = count.clone();
    let finished = Rc::new(Cell::new(0));
    let end = finished.clone();
    let thread = |name: &str| AktorNew {
        name: name.into(),
        kind: AktorKind::TokioThread(AktorStuck::Kill),
        start: aktor::AktorStart::Ready(async || 85_u32),
        end: (),
    };

    let actors = executor
        .run_until(async {
            let actors = aktor_start(AktorSetup {
                actors: (
                    thread("first"),
                    AktorNew {
                        name: "local counter".into(),
                        kind: AktorKind::TokioLocal {
                            executor: &executor,
                        },
                        start: aktor::AktorStart::Ready(async || Counter(Rc::new(Cell::new(0)))),
                        end: async move |counter: Counter| {
                            end.set(counter.0.get());
                        },
                    }
                    .hooks(AktorHooks {
                        intervals: vec![],
                        before_each: move |_: &mut Counter, _: AktorOperation| {
                            before.set(before.get() + 1);
                        },
                        after_each: (),
                    }),
                    thread("last"),
                ),
                on_close: |_| {},
                grace: aktor::AktorGrace {
                    duration: Duration::from_secs(5),
                    process: aktor::AktorProcess::KeepRunning,
                },
            });

            let (actors, _) = actors.await.er_test()?;
            ErTest::Ok(actors)
        })
        .await?;

    assert_eq!(user_count(&actors.0).await, 85);
    assert_eq!(user_count(&actors.2).await, 85);

    tokio::time::pause();

    let mut request = Box::pin(local_add(&actors.1, 10).timeout(Duration::from_secs(85)));
    let mut context = std::task::Context::from_waker(std::task::Waker::noop());

    assert!(request.as_mut().poll(&mut context).is_pending());
    tokio::time::advance(Duration::from_secs(86)).await;
    assert!(matches!(
        request.as_mut().poll(&mut context),
        std::task::Poll::Ready(Err(AktorTimeoutError { .. }))
    ));
    drop(request);
    tokio::time::resume();

    executor
        .run_until(async {
            assert_eq!(local_add(&actors.1, 5).await, Ok(15));

            let (sender, mut results) = local_add::latest(&actors.1);

            sender.send(3);
            assert_eq!(results.next().await, Some(Ok(18)));

            assert!(!actors.close_now().await.failed());
            assert_eq!(count.get(), 3);
            assert_eq!(finished.get(), 18);

            let actors = aktor_start(AktorSetup {
                actors: AktorNew {
                    name: "supplied executor".into(),
                    kind: AktorKind::Local::<local::clock::Tokio>(),
                    start: aktor::AktorStart::Ready(async || Counter(Rc::new(Cell::new(0)))),
                    end: (),
                },
                on_close: |_| {},
                grace: AktorLocalGrace {
                    duration: Duration::from_secs(5),
                    spawn: |future| {
                        tokio::task::spawn_local(future);
                    },
                },
            });
            let (actors, _) = actors.await.er_test()?;

            assert_eq!(local_add(&actors, 85).await, Ok(85));

            let (sender, mut results) = local_add::latest(&actors);

            sender.send(1);
            assert_eq!(results.next().await, Some(Ok(86)));

            let report = actors.close_now().await;

            assert!(!report.failed(), "{report}");

            ErTest::Ok(())
        })
        .await?;

    Ok(())
}

#[tokio::test(start_paused = true)]
async fn local_time() -> ErTest {
    use futures_util::FutureExt;
    use local::clock::{AktorGroupClock, Tokio};

    tokio::time::advance(Duration::from_secs(30)).await;

    let mut wait = Tokio::wait(Tokio::deadline(Duration::from_secs(5)));

    assert!((&mut wait).now_or_never().is_none());
    tokio::time::advance(Duration::from_secs(4)).await;
    assert!((&mut wait).now_or_never().is_none());
    tokio::time::advance(Duration::from_secs(1)).await;
    wait.await;

    let executor = tokio::task::LocalSet::new();

    executor
        .run_until(async {
            let ticks = Rc::new(Cell::new(0));
            let ticked = Rc::new(Notify::new());
            let count = ticks.clone();
            let notify = ticked.clone();
            let cleaned = Rc::new(Cell::new(0));
            let end = cleaned.clone();
            let actors = aktor_start(AktorSetup {
                actors: AktorNew {
                    name: "virtual time".into(),
                    kind: AktorKind::Local::<Tokio>(),
                    start: aktor::AktorStart::Ready(async || ()),
                    end: async move |_: ()| {
                        tokio::time::sleep(Duration::from_secs(4)).await;
                        end.set(end.get() + 1);
                    },
                }
                .hooks(AktorHooks {
                    intervals: vec![AktorInterval::new(
                        Duration::from_secs(5),
                        async move |_: &mut ()| {
                            count.set(count.get() + 1);
                            notify.notify_one();
                        },
                    )],
                    before_each: (),
                    after_each: (),
                }),
                on_close: |_| {},
                grace: AktorLocalGrace {
                    duration: Duration::from_secs(5),
                    spawn: |future| {
                        tokio::task::spawn_local(future);
                    },
                },
            });
            let (actors, _) = actors.await.er_test()?;

            tokio::task::yield_now().await;
            tokio::time::advance(Duration::from_secs(4)).await;
            tokio::task::yield_now().await;
            assert_eq!(ticks.get(), 0);
            tokio::time::advance(Duration::from_secs(1)).await;
            ticked.notified().await;
            assert_eq!(ticks.get(), 1);

            let mut shutdown = actors.close_now();

            assert!((&mut shutdown).now_or_never().is_none());
            tokio::task::yield_now().await;
            tokio::time::advance(Duration::from_secs(3)).await;
            assert!((&mut shutdown).now_or_never().is_none());
            assert_eq!(cleaned.get(), 0);
            tokio::time::advance(Duration::from_secs(1)).await;

            let report = shutdown.await;

            assert!(!report.failed(), "{report}");
            assert_eq!(cleaned.get(), 1);

            ErTest::Ok(())
        })
        .await?;

    Ok(())
}

#[tokio::test]
async fn local_deadline() -> ErTest {
    use futures_util::FutureExt;

    struct Clock;
    impl local::clock::AktorGroupClock for Clock {
        type Deadline = ();

        fn deadline(_: Duration) {}

        fn wait(_: ()) -> message::LocalFuture<'static, ()> {
            Box::pin(async {})
        }
    }

    let driver = Rc::new(std::cell::RefCell::new(None));
    let task = driver.clone();
    let spawn = move |future| {
        task.borrow_mut().replace(future);
    };
    let observed = Rc::new(Cell::new(false));
    let seen = observed.clone();
    let start = aktor_start(AktorSetup {
        actors: AktorNew {
            name: "pending setup".into(),
            kind: AktorKind::Local::<Clock>(),
            start: aktor::AktorStart::Ready(async || {
                core::future::pending::<()>().await;
                0u32
            }),
            end: (),
        },
        on_close: async move |_| {
            seen.set(true);
            core::future::pending::<()>().await;
        },
        grace: AktorLocalGrace {
            duration: Duration::from_secs(1),
            spawn,
        },
    });
    let mut driver = driver.take().er_test()?;
    assert!((&mut driver).now_or_never().is_none());
    drop(start);
    driver.await;
    assert!(observed.get());

    Ok(())
}

#[tokio::test]
async fn driver_loss_during_callback() -> ErTest {
    use futures_util::FutureExt;

    let (release, held) = tokio::sync::oneshot::channel();
    let (opening, mut driver) = super::manual::launch(
        AktorNew {
            name: "local owner".into(),
            kind: AktorKind::Local::<local::clock::Tokio>(),
            start: AktorStart::Ready(async || ()),
            end: (),
        },
        Duration::from_secs(5),
        async move |_| held.await.unwrap(),
    );
    assert!(support::poll(&mut driver).is_pending());
    let (app, _) = opening.await.er_test()?;

    drop(driver);
    assert!(app.wait_until_closed().now_or_never().is_none());

    release.send(()).er_test()?;
    let report = tokio::time::timeout(Duration::from_secs(1), app.wait_until_closed()).await?;
    assert!(report.failed());
    assert_eq!(report.to_string(), app.close_now().await.to_string());
    Ok(())
}

#[tokio::test]
async fn local_driver_loss() -> ErTest {
    {
        struct HookPanic;
        impl Drop for HookPanic {
            fn drop(&mut self) {
                panic!("observer panic payload dropped");
            }
        }
        let (observed, received) = tokio::sync::oneshot::channel();
        let (opening, mut driver) = super::manual::launch(
            AktorNew {
                name: "local owner".into(),
                kind: AktorKind::Local::<local::clock::Tokio>(),
                start: AktorStart::Ready(async || ()),
                end: (),
            },
            Duration::from_secs(1),
            move |report| -> () {
                observed.send(report.to_string()).unwrap();
                std::panic::panic_any(HookPanic);
            },
        );
        assert!(support::poll(&mut driver).is_pending());
        let (group, _) = opening.await.er_test()?;
        let stop = group.close_now();
        let report = tokio::time::timeout(Duration::from_secs(1), driver)
            .await?
            .er_test()?
            .to_string();
        assert_eq!(received.await.er_test()?, report);
        assert_eq!(stop.await.to_string(), report);
    }
    {
        struct UnpolledHook;
        impl Drop for UnpolledHook {
            fn drop(&mut self) {
                panic!("unpolled hook drop died");
            }
        }

        let driver = Rc::new(std::cell::RefCell::new(None));
        let task = driver.clone();
        let hook = UnpolledHook;
        let seen = Rc::new(Cell::new(None));
        let callback = seen.clone();
        let started = aktor_start(AktorSetup {
            actors: AktorNew {
                name: "unpolled local owner".into(),
                kind: AktorKind::Local::<local::clock::Tokio>(),
                start: aktor::AktorStart::Try(async || {
                    core::future::pending::<Result<u32, ((), String)>>().await
                }),
                end: (),
            }
            .hooks(AktorHooks {
                before_each: move |_: &mut u32, _: AktorOperation| {
                    let _keep = &hook;
                },
                after_each: (),
                intervals: vec![],
            }),
            on_close: async move |report: AktorShutdownReport| {
                tokio::task::yield_now().await;
                callback.set(Some(report.failed()));
            },
            grace: AktorLocalGrace {
                duration: Duration::from_secs(5),
                spawn: move |future| {
                    task.borrow_mut().replace(future);
                },
            },
        });
        let running = driver.take().er_test()?;

        let dropped = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(running)));

        assert!(
            dropped.is_ok(),
            "owner destruction escaped the group driver"
        );

        let (_, report) =
            er_assert_err!(tokio::time::timeout(Duration::from_secs(2), started).await?);
        assert_eq!(seen.get(), None);
        assert!(report.to_string().contains("unpolled hook"));
    }

    let executor = tokio::task::LocalSet::new();

    executor
        .run_until(async {
            let cleaned = Rc::new(Cell::new(false));
            let end = cleaned.clone();
            let failed_cleaned = Rc::new(Cell::new(false));
            let failed_end = failed_cleaned.clone();
            let first = AktorNew {
                name: "faulty local owner".into(),
                kind: AktorKind::Local::<local::clock::Tokio>(),
                start: aktor::AktorStart::Ready(async || Counter(Rc::new(Cell::new(0)))),
                end: async move |_: Counter| {
                    failed_end.set(true);
                },
            }
            .hooks(AktorHooks {
                intervals: vec![],
                before_each: |_: &mut Counter, _: AktorOperation| panic!("local operation died"),
                after_each: (),
            });

            let second = AktorNew {
                name: "other local owner".into(),
                kind: AktorKind::Local::<local::clock::Tokio>(),
                start: aktor::AktorStart::Ready(async || Counter(Rc::new(Cell::new(0)))),
                end: async move |_: Counter| {
                    end.set(true);
                },
            };

            let actors = aktor_start(AktorSetup {
                actors: (first, second),
                on_close: |_| {},
                grace: AktorLocalGrace {
                    duration: Duration::from_secs(5),
                    spawn: |future| {
                        tokio::task::spawn_local(future);
                    },
                },
            });
            let (actors, _) = actors.await.er_test()?;
            let reply = add(&actors.0, 1).send().await;
            let report = actors.wait_until_closed().await;

            assert!(report.failed());
            assert!(
                failed_cleaned.get(),
                "the failing owner's cleanup was skipped"
            );
            assert!(
                cleaned.get(),
                "another owner's cleanup was cancelled by the panic"
            );
            assert!(report.to_string().contains("local operation died"));
            drop(reply);

            ErTest::Ok(())
        })
        .await?;

    let executor = tokio::task::LocalSet::new();
    let actors = executor
        .run_until(async {
            let actors = aktor_start(AktorSetup {
                actors: AktorNew {
                    name: "local counter".into(),
                    kind: AktorKind::TokioLocal {
                        executor: &executor,
                    },
                    start: aktor::AktorStart::Ready(async || Counter(Rc::new(Cell::new(0)))),
                    end: (),
                },
                on_close: |_| {},
                grace: aktor::AktorGrace {
                    duration: Duration::from_secs(5),
                    process: aktor::AktorProcess::KeepRunning,
                },
            });

            let (actors, _) = actors.await.er_test()?;
            ErTest::Ok(actors)
        })
        .await?;

    drop(executor);

    let report = tokio::time::timeout(Duration::from_secs(1), actors.wait_until_closed())
        .await
        .er_test()?;

    assert!(report.failed());

    let executor = tokio::task::LocalSet::new();

    executor
        .run_until(async {
            let actors = aktor_start(AktorSetup {
                actors: AktorNew {
                    name: "local failure".into(),
                    kind: AktorKind::TokioLocal {
                        executor: &executor,
                    },
                    start: aktor::AktorStart::Ready(async || Counter(Rc::new(Cell::new(0)))),
                    end: (),
                }
                .hooks(AktorHooks {
                    intervals: vec![],
                    before_each: |_: &mut Counter, _: AktorOperation| {
                        panic!("before died");
                    },
                    after_each: (),
                }),
                on_close: |_| {},
                grace: aktor::AktorGrace {
                    duration: Duration::from_secs(5),
                    process: aktor::AktorProcess::KeepRunning,
                },
            });
            let (actors, _) = actors.await.er_test()?;

            let reply = add(&actors, 1).send().await;
            let report =
                tokio::time::timeout(Duration::from_secs(5), actors.wait_until_closed()).await?;
            assert!(reply.now_or_never().is_none());
            assert!(report.to_string().contains("before died"));

            struct Hook;
            impl Drop for Hook {
                fn drop(&mut self) {
                    panic!("hook drop died");
                }
            }

            for cleanup_fails in [false, true] {
                let hook = Hook;
                let actors = aktor_start(AktorSetup {
                    actors: AktorNew {
                        name: "local hook drop".into(),
                        kind: AktorKind::TokioLocal {
                            executor: &executor,
                        },
                        start: aktor::AktorStart::Ready(async || 85_u32),
                        end: async move |_: u32| {
                            if cleanup_fails {
                                Err(((), String::from("primary cleanup failed")))
                            } else {
                                Ok(())
                            }
                        },
                    }
                    .hooks(AktorHooks {
                        intervals: vec![],
                        before_each: move |_: &mut u32, _: AktorOperation| {
                            let _keep = &hook;
                        },
                        after_each: (),
                    }),
                    on_close: |_| {},
                    grace: aktor::AktorGrace {
                        duration: Duration::from_secs(5),
                        process: aktor::AktorProcess::KeepRunning,
                    },
                });
                let (actors, _) = actors.await.er_test()?;

                let (_input, mut output) = user_count::latest(&actors);
                let report = actors.close_now().await.to_string();
                assert!(report.contains("hook drop died"), "{report}");
                if cleanup_fails {
                    assert!(report.contains("primary cleanup failed"), "{report}");
                }
                assert!(output.next().now_or_never().is_none());
            }

            ErTest::Ok(())
        })
        .await?;

    Ok(())
}
