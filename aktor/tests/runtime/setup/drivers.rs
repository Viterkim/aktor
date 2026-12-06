use super::*;
use std::time::Duration;

#[tokio::test]
async fn interval_launch() -> ErTest {
    let executor = tokio::task::LocalSet::new();

    executor
        .run_until(async {
            for accepted in [0, 1] {
                let launches = Rc::new(Cell::new(0));
                let launched = launches.clone();
                let cleaned = Rc::new(Cell::new(0));
                let end = cleaned.clone();
                let observed = Rc::new(std::cell::RefCell::new(None));
                let callback = observed.clone();
                let tasks = Rc::new(std::cell::RefCell::new(Vec::new()));
                let spawned = tasks.clone();
                let startup = aktor_start(AktorSetup {
                    actors: AktorNew {
                        name: "local interval launch".into(),
                        kind: AktorKind::Local::<local::clock::Tokio, _, _>(move |future| {
                            let index = launched.get();
                            launched.set(index + 1);

                            if index == accepted + 1 {
                                return Err(((), String::from("interval launcher rejected")));
                            }

                            spawned.borrow_mut().push(tokio::task::spawn_local(future));
                            Ok::<(), ((), String)>(())
                        }),
                        start: aktor::AktorStart::Ready(async || ()),
                        end: async move |_: ()| end.set(end.get() + 1),
                        hooks: AktorHooks {
                            intervals: (0..=accepted)
                                .map(|_| {
                                    AktorInterval::new(
                                        Duration::from_secs(60),
                                        async |_: &mut ()| {},
                                    )
                                })
                                .collect(),
                            before_each: (),
                            after_each: (),
                        },
                        capacity: 32,
                    },
                    on_close: move |report| *callback.borrow_mut() = Some(report),
                    grace: Duration::from_secs(1),
                });
                let (_, report_text) = startup.await.err().expect("interval launch succeeded");
                let tasks = std::mem::take(&mut *tasks.borrow_mut());

                for task in tasks {
                    tokio::time::timeout(Duration::from_secs(1), task)
                        .await
                        .expect("accepted launcher task survived rollback")
                        .er_test()?;
                }

                assert_eq!(report_text.matches("interval launcher rejected").count(), 1);
                assert_eq!(cleaned.get(), 0);
                assert!(observed.borrow().is_none());
            }

            ErTest::Ok(())
        })
        .await?;

    Ok(())
}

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
                            move |future| {
                                spawn.spawn_local(future);
                                Ok::<(), ((), String)>(())
                            },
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
                        hooks: AktorHooks {
                            intervals: vec![],
                            before_each: move |_: &mut Counter, _: operation::Operation| {
                                log.set(log.get() + 1);
                            },
                            after_each: (),
                        },
                        capacity: 32,
                    },
                    on_close: |_| {},
                    grace: Duration::from_millis(100),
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
                    let report = tokio::time::timeout(
                        Duration::from_millis(200),
                        actors.wait_until_closed(),
                    )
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
                                move |future| {
                                    spawn.spawn_local(future);
                                    Ok::<(), ((), String)>(())
                                },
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
                            hooks: AktorHooks {
                                intervals: vec![],
                                before_each: move |_: &mut u32, _: operation::Operation| {
                                    if phase == 1 {
                                        panic!("before died");
                                    }
                                },
                                after_each: move |_: &mut u32, _: operation::Operation| {
                                    if phase == 2 {
                                        panic!("after died");
                                    }
                                },
                            },
                            capacity: 1,
                        },
                        on_close: |_| {},
                        grace: Duration::from_secs(1),
                    })
                    .await
                    .er_test()?;

                    local::Request::new(
                        &*app,
                        operation::Operation {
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
                    if cleanup_failure == 1 {
                        assert!(report.contains("cleanup refused"), "{report}");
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
    use futures_util::FutureExt;
    use std::panic::AssertUnwindSafe;
    #[aktor]
    async fn crash(_: &mut u32) {
        panic!("cross core died");
    }

    for cleanup_failure in 0..3 {
        let (handle, owner) = cross_core::channel::<u32>(1).unwrap();
        let completion = handle.completion();

        crash(&handle).cast().await.er_test()?;

        let cleaned = Rc::new(Cell::new(0));
        let cleanup = cleaned.clone();
        let result = AssertUnwindSafe(owner.run_with(
            async || Ok(7),
            async move |_| {
                cleanup.set(cleanup.get() + 1);

                match cleanup_failure {
                    1 => Err((cross_core::OwnerError::Completion, "cleanup refused".into())),
                    2 => panic!("cleanup died"),
                    _ => Ok(()),
                }
            },
        ))
        .catch_unwind()
        .await;

        assert_eq!(
            er_assert_err!(result).downcast_ref::<&str>(),
            Some(&"cross core died")
        );
        assert_eq!(cleaned.get(), 1);
        let report = er_assert_err!(completion.await).1;
        if cleanup_failure == 1 {
            assert!(report.contains("cleanup refused"));
        }
    }

    Ok(())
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
        hooks: AktorHooks::NONE,
        capacity: 32,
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
                        hooks: AktorHooks {
                            intervals: vec![],
                            before_each: move |_: &mut Counter, _: operation::Operation| {
                                before.set(before.get() + 1);
                            },
                            after_each: (),
                        },
                        capacity: 32,
                    },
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
                    kind: AktorKind::Local::<local::clock::Tokio, _, _>(|future| {
                        tokio::task::spawn_local(future);
                        Ok::<(), ((), String)>(())
                    }),
                    start: aktor::AktorStart::Ready(async || Counter(Rc::new(Cell::new(0)))),
                    end: (),
                    hooks: AktorHooks::NONE,
                    capacity: 32,
                },
                on_close: |_| {},
                grace: Duration::from_secs(5),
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
                    kind: AktorKind::Local::<Tokio, _, _>(|future| {
                        tokio::task::spawn_local(future);
                        Ok::<(), ((), String)>(())
                    }),
                    start: aktor::AktorStart::Ready(async || ()),
                    end: async move |_: ()| {
                        tokio::time::sleep(Duration::from_secs(4)).await;
                        end.set(end.get() + 1);
                    },
                    hooks: AktorHooks {
                        intervals: vec![AktorInterval::new(
                            Duration::from_secs(5),
                            async move |_: &mut ()| {
                                count.set(count.get() + 1);
                                notify.notify_one();
                            },
                        )],
                        before_each: (),
                        after_each: (),
                    },
                    capacity: 32,
                },
                on_close: |_| {},
                grace: Duration::from_secs(5),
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
        Ok::<(), ((), String)>(())
    };
    let observed = Rc::new(Cell::new(false));
    let seen = observed.clone();
    let start = aktor_start(AktorSetup {
        actors: AktorNew {
            name: "pending setup".into(),
            kind: AktorKind::Local::<Clock, _, _>(spawn),
            start: aktor::AktorStart::Ready(async || {
                core::future::pending::<()>().await;
                0u32
            }),
            end: (),
            hooks: AktorHooks::NONE,
            capacity: 1,
        },
        on_close: async move |_| {
            seen.set(true);
            core::future::pending::<()>().await;
        },
        grace: Duration::from_secs(1),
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

    let driver = Rc::new(Cell::new(None));
    let slot = driver.clone();
    let spawn = move |future| {
        slot.set(Some(future));
        Ok::<(), ((), String)>(())
    };
    let (release, held) = tokio::sync::oneshot::channel();
    let (app, _) = aktor_start(AktorSetup {
        actors: AktorKind::Local::<local::clock::Tokio, _, _>(spawn),
        on_close: async move |_| held.await.unwrap(),
        grace: Duration::from_secs(5),
    })
    .await
    .er_test()?;

    drop(driver.take().er_test()?);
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
        let (opening, driver) = super::manual::launch::<local::clock::Tokio, _, _, _, _, _>(
            AktorKind::Local::<local::clock::Tokio, _, _>(|_| -> Result<(), ((), String)> {
                panic!("second driver")
            }),
            Duration::from_secs(1),
            move |report| -> () {
                observed.send(report.to_string()).unwrap();
                std::panic::panic_any(HookPanic);
            },
        );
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
                kind: AktorKind::Local::<local::clock::Tokio, _, _>(move |future| {
                    task.borrow_mut().replace(future);
                    Ok::<(), ((), String)>(())
                }),
                start: aktor::AktorStart::Try(async || {
                    core::future::pending::<Result<u32, ((), String)>>().await
                }),
                end: (),
                hooks: AktorHooks {
                    before_each: move |_: &mut u32, _: operation::Operation| {
                        let _keep = &hook;
                    },
                    after_each: (),
                    intervals: vec![],
                },
                capacity: 32,
            },
            on_close: async move |report: AktorShutdownReport| {
                tokio::task::yield_now().await;
                callback.set(Some(report.failed()));
            },
            grace: Duration::from_secs(5),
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
                kind: AktorKind::Local::<local::clock::Tokio, _, _>(|future| {
                    tokio::task::spawn_local(future);
                    Ok::<(), ((), String)>(())
                }),
                start: aktor::AktorStart::Ready(async || Counter(Rc::new(Cell::new(0)))),
                end: async move |_: Counter| {
                    failed_end.set(true);
                },
                hooks: AktorHooks {
                    intervals: vec![],
                    before_each: |_: &mut Counter, _: operation::Operation| {
                        panic!("local operation died")
                    },
                    after_each: (),
                },
                capacity: 32,
            };

            let second = AktorNew {
                name: "other local owner".into(),
                kind: AktorKind::Local::<local::clock::Tokio, _, _>(|_| {
                    Err(((), String::from("driver already started")))
                }),
                start: aktor::AktorStart::Ready(async || Counter(Rc::new(Cell::new(0)))),
                end: async move |_: Counter| {
                    end.set(true);
                },
                hooks: AktorHooks::NONE,
                capacity: 32,
            };

            let actors = aktor_start(AktorSetup {
                actors: (first, second),
                on_close: |_| {},
                grace: Duration::from_secs(5),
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
                    hooks: AktorHooks::NONE,
                    capacity: 32,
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
                    hooks: AktorHooks {
                        intervals: vec![],
                        before_each: |_: &mut Counter, _: operation::Operation| {
                            panic!("before died");
                        },
                        after_each: (),
                    },
                    capacity: 32,
                },
                on_close: |_| {},
                grace: aktor::AktorGrace {
                    duration: Duration::from_secs(5),
                    process: aktor::AktorProcess::KeepRunning,
                },
            });
            let (actors, _) = actors.await.er_test()?;

            let lost = tokio::time::timeout(Duration::from_millis(200), add(&actors, 1)).await;
            let report = actors.wait_until_closed().await;
            assert!(lost.is_err());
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
                        hooks: AktorHooks {
                            intervals: vec![],
                            before_each: move |_: &mut u32, _: operation::Operation| {
                                let _keep = &hook;
                            },
                            after_each: (),
                        },
                        capacity: 32,
                    },
                    on_close: |_| {},
                    grace: aktor::AktorGrace {
                        duration: Duration::from_secs(5),
                        process: aktor::AktorProcess::KeepRunning,
                    },
                });
                let (actors, _) = actors.await.er_test()?;

                let (_input, mut output) = user_count::latest(&actors);
                let report = actors.close_now().await;

                assert!(report.failed());

                assert!(report.to_string().contains(if cleanup_fails {
                    "primary cleanup failed"
                } else {
                    "hook drop died"
                }));
                let lost = tokio::time::timeout(Duration::from_millis(50), output.next()).await;
                assert!(lost.is_err());
            }

            ErTest::Ok(())
        })
        .await?;

    Ok(())
}
