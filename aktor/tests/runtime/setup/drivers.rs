use super::*;
use std::time::Duration;

#[tokio::test]
async fn custom() -> ErTest {
    let executor = tokio::task::LocalSet::new();

    executor
        .run_until(async {
            for mode in 0..4 {
                let entered = Arc::new(Notify::new());
                let signal = entered.clone();
                let ended = Rc::new(Cell::new(None));
                let end = ended.clone();
                let actor = AktorNew {
                    name: "custom counter".into(),
                    kind: AktorKind::Custom {
                        stuck: aktor::AktorStuck::Cancel,
                        serve: async move |mut runner: AktorInbox<'_, Counter>| {
                            if mode == 2 {
                                signal.notified().await;
                                return;
                            }

                            if mode == 3 {
                                signal.notify_one();
                                core::future::pending::<()>().await;
                            }

                            if mode == 1 {
                                drop(runner.next().await);
                            }

                            while let Some(call) = runner.next().await {
                                call.run().await;
                            }
                        },
                    },
                    start: aktor::AktorStart::Ready(async || Counter(Rc::new(Cell::new(0)))),
                    end: async move |state: Counter| end.set(Some(state.0.get())),
                };

                let actors = aktor_main(local_setup(
                    local::clock::Tokio,
                    if mode == 3 {
                        Duration::from_millis(100)
                    } else {
                        Duration::from_secs(5)
                    },
                    async |app| app.start(actor, ()).await,
                ))
                .await
                .er_test()?;

                if mode == 3 {
                    entered.notified().await;

                    assert!(actors.close_now().await.is_err());
                    assert_eq!(ended.get(), Some(0));
                } else if mode == 2 {
                    entered.notify_one();

                    let report = actors.closed().await.unwrap_err().1;

                    assert_eq!(ended.get(), Some(0));
                    assert!(
                        report.contains("runner stopped before draining its calls"),
                        "{report}"
                    );
                } else if mode == 1 {
                    drop(add(&actors, 3).push());
                    drop(add(&actors, 4).push());

                    let closed = tokio::time::timeout(Duration::from_secs(5), actors.closed())
                        .await
                        .expect("discarded call left the custom runner alive");

                    assert_eq!(ended.get(), Some(0));
                    let text = closed.unwrap_err().1;
                    assert!(
                        text.contains("runner dropped a call without running it"),
                        "{text}"
                    );
                } else {
                    assert_eq!(add(&actors, 3).await, Ok(3));

                    let (input, mut output) = add::latest(&actors);

                    input.send(4);

                    actors.close_now().await.er_test()?;

                    assert_eq!(ended.get(), Some(7));
                    assert_eq!(output.next().await, Some(Ok(7)));
                    assert!(output.next().await.is_none());
                    drop(input);
                }
            }

            ErTest::Ok(())
        })
        .await?;

    Ok(())
}

#[tokio::test]
async fn local_panic() -> ErTest {
    let executor = tokio::task::LocalSet::new();

    executor
        .run_until(async {
            for loop_dies in [false, true] {
                let actor = AktorNew {
                    name: "local panic".into(),
                    kind: AktorKind::Custom {
                        stuck: AktorStuck::Cancel,
                        serve: async move |mut runner: AktorInbox<'_, u32>| {
                            // Dying before a call would fail the start instead.
                            if loop_dies {
                                drop(runner.next().await);
                                panic!("custom died");
                            }

                            local::serve(runner).await
                        },
                    },
                    start: AktorStart::Ready(async || 7_u32),
                    end: async |_: u32| -> Result<(), ((), String)> { panic!("cleanup died") },
                };

                let app = aktor_main(local_setup(
                    local::clock::Tokio,
                    Duration::from_secs(1),
                    async |app| app.start(actor, ()).await,
                ))
                .await
                .er_test()?;

                drop(local_call(&app, async |_: &mut u32| panic!("operation died")).push());

                let report = app.closed().await.unwrap_err().1;
                let first = if loop_dies {
                    "custom died"
                } else {
                    "operation died"
                };
                assert!(
                    report.contains(first) && report.contains("cleanup died"),
                    "{report}"
                );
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
            let actor = AktorNew {
                name: "panicking actor".into(),
                kind: AktorKind::EmbassyCrossCore {
                    stuck: AktorStuck::Cancel,
                },
                start: AktorStart::Ready(async || 7_u32),
                end: async |_: u32| -> Result<(), ((), String)> { panic!("cleanup died") },
            };

            let app = aktor_main(local_setup(
                local::clock::Embassy,
                Duration::from_secs(1),
                async |app| app.start(actor, ()).await,
            ))
            .await
            .er_test()?;

            drop(crash(&app).push());
            let report = app.closed().await.unwrap_err().1;
            assert!(
                report.contains("cross core died") && report.contains("cleanup died"),
                "{report}"
            );
            ErTest::Ok(())
        })
        .await
}

#[tokio::test]
async fn call_while_the_executor_rests() -> ErTest {
    let executor = tokio::task::LocalSet::new();
    let actor = AktorNew {
        name: "local counter".into(),
        kind: AktorKind::TokioLocal {
            stuck: AktorStuck::Cancel,
            executor: &executor,
        },
        start: AktorStart::Ready(async || 85_u32),
        end: (),
    };
    let app = executor
        .run_until(aktor_main(main_setup(
            Duration::from_secs(5),
            async |app| app.start(actor, ()).await,
        )))
        .await
        .er_test()?;

    let reply = user_count(&app).push();
    assert_eq!(executor.run_until(reply).await, 85);

    executor.run_until(app.close_now()).await.er_test()?;
    Ok(())
}

#[tokio::test]
async fn local_deadline() -> ErTest {
    struct Clock;
    impl local::clock::AktorGroupClock for Clock {
        type Deadline = ();

        fn deadline(_: Duration) {}

        fn wait(_: ()) -> message::LocalFuture<'static, ()> {
            Box::pin(async {})
        }
    }

    let observed = Rc::new(Cell::new(false));
    let seen = observed.clone();
    let actor = AktorNew {
        name: "pending setup".into(),
        kind: AktorKind::Local {
            stuck: aktor::AktorStuck::Cancel,
        },
        start: aktor::AktorStart::Ready(async || {
            core::future::pending::<()>().await;
            0u32
        }),
        end: (),
    };

    let (opening, mut driver) = manual::launch(
        Clock,
        async |app| app.start(actor, ()).await,
        Duration::from_secs(1),
        async move |_| {
            seen.set(true);
            core::future::pending::<()>().await;
        },
        core::num::NonZeroU128::MIN,
    );
    assert!(support::poll(&mut driver).is_pending());
    drop(opening);
    driver.await;
    assert!(observed.get());

    Ok(())
}

#[tokio::test]
async fn driver_loss_during_callback() -> ErTest {
    use futures_util::FutureExt;

    let (release, held) = tokio::sync::oneshot::channel();
    let actor = AktorNew {
        name: "local owner".into(),
        kind: AktorKind::Local {
            stuck: aktor::AktorStuck::Cancel,
        },
        start: AktorStart::Ready(async || ()),
        end: (),
    };
    let (opening, mut driver) = manual::launch(
        local::clock::Tokio,
        async |app| app.start(actor, ()).await,
        Duration::from_secs(5),
        async move |_| held.await.unwrap(),
        core::num::NonZeroU128::MIN,
    );
    assert!(support::poll(&mut driver).is_pending());
    let app = opening.await.er_test()?;

    drop(driver);
    let waiting = tokio::task::LocalSet::new();
    let first = waiting.spawn_local(app.closed());
    let closed = waiting
        .run_until(async {
            tokio::task::yield_now().await;
            assert!(app.closed().now_or_never().is_none());

            release.send(()).unwrap();
            tokio::time::timeout(Duration::from_secs(1), first).await
        })
        .await??;
    assert!(closed.is_err());
    assert_eq!(closed, app.close_now().await);
    Ok(())
}

#[tokio::test]
async fn on_close_panics() -> ErTest {
    struct HookPanic;
    impl Drop for HookPanic {
        fn drop(&mut self) {
            panic!("observer panic payload dropped");
        }
    }

    let actor = AktorNew {
        name: "local owner".into(),
        kind: AktorKind::Local {
            stuck: AktorStuck::Cancel,
        },
        start: AktorStart::Ready(async || ()),
        end: (),
    };
    let (opening, mut driver) = manual::launch(
        local::clock::Tokio,
        async |app| app.start(actor, ()).await,
        Duration::from_secs(1),
        async |_| {
            std::panic::panic_any(HookPanic);
        },
        core::num::NonZeroU128::MIN,
    );
    assert!(support::poll(&mut driver).is_pending());

    let app = opening.await.er_test()?;
    let closed = app.close_now();
    tokio::time::timeout(Duration::from_secs(1), driver).await?;
    closed.await.er_test()?;
    Ok(())
}

#[tokio::test]
async fn driver_loss_during_start() -> ErTest {
    struct UnpolledHook;
    impl Drop for UnpolledHook {
        fn drop(&mut self) {
            panic!("unpolled hook drop died");
        }
    }

    let hook = UnpolledHook;
    let actor = AktorNew {
        name: "unpolled local owner".into(),
        kind: AktorKind::Local {
            stuck: AktorStuck::Cancel,
        },
        start: AktorStart::Ready(core::future::pending::<u32>),
        end: (),
    }
    .hooks(AktorHooks {
        before_each: Some(Box::new(move |_: &mut u32, _: AktorOperation| {
            let _keep = &hook;
        })),
        ..AktorHooks::NONE
    });

    let (started, running) = manual::launch(
        local::clock::Tokio,
        async |app| app.start(actor, ()).await,
        Duration::from_secs(5),
        async |_| {},
        core::num::NonZeroU128::MIN,
    );
    drop(running);

    let (_, report) = er_assert_err!(tokio::time::timeout(Duration::from_secs(2), started).await?);
    assert!(report.contains("unpolled hook"), "{report}");
    Ok(())
}
