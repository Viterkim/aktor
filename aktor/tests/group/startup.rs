use super::*;
use er::*;

#[cfg(feature = "std_thread")]
#[test]
fn mixed_group_runtime() -> ErTest {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .er_test()?;
    let actors = runtime.block_on(async {
        let standard = AktorNew {
            name: "standard".into(),
            kind: AktorKind::StdThread(AktorStuck::Kill),
            start: aktor::AktorStart::Ready(async || ()),
            end: (),
        };
        let actors = aktor_main(AktorMainSetup {
            start: async |app| -> Result<(), (Infallible, String)> {
                app.start(standard, ()).await;
                app.start(support::thread_actor((), 1), ()).await;

                Ok(())
            },
            on_close: |_| {},
            grace: aktor::AktorGrace {
                duration: Duration::from_secs(1),
                process: aktor::AktorProcess::KeepRunning,
            },
        })
        .await
        .er_test()?;
        ErTest::Ok(actors)
    })?;

    drop(runtime);

    aktor::executor::block_on(actors.close_now())
        .into_result()
        .er_test()?;

    Ok(())
}

#[tokio::test]
async fn startup_failure() -> ErTest {
    use aktor::{
        AktorApp, AktorJobOutput, AktorRunnerSetup, AktorRunnerStarting, AktorShutdownOutput,
        AktorShutdownReport, AktorStartError, aktor_runner,
    };

    async fn run<Start, S, Form, F, O, Mode>(
        app: &impl AktorApp,
        setup: AktorRunnerSetup<Start, F, S, O>,
    ) -> Result<AktorShutdownReport, (AktorStartError<S::Err>, String)>
    where
        Start: AsyncFnOnce(&AktorRunnerStarting) -> S,
        S: AktorJobOutput<Form>,
        F: FnOnce(AktorShutdownReport) -> O + Send + 'static,
        O: AktorShutdownOutput<Mode, Future: Send + 'static>,
    {
        let runner = aktor_runner(app, setup).await?;

        Ok(runner.close_now().await)
    }

    const CAUSE: &str = "setup went wrong";

    let cleaned = Arc::new(AtomicBool::new(false));
    let closed = cleaned.clone();
    let started = start(AktorNew {
        name: "opened resource".into(),
        kind: AktorKind::TokioThread(AktorStuck::Kill),
        start: aktor::AktorStart::Ready(async || ()),
        end: move |_| {
            closed.store(true, Ordering::SeqCst);
        },
    })
    .await;

    let failing = AktorNew {
        name: "failed setup".into(),
        kind: AktorKind::TokioThread(AktorStuck::Leave),
        start: aktor::AktorStart::Try(async || Err::<(), _>(((), String::from(CAUSE)))),
        end: |_| (),
    };
    let attempt = run(
        &started,
        AktorRunnerSetup {
            start: async |runner| runner.start(failing, ()).await,
            grace: Duration::from_secs(1),
            on_close: async |_| {},
        },
    );
    let (_, report) = er_assert_err!(attempt.await);
    assert!(!cleaned.load(Ordering::SeqCst));

    assert_eq!(report.matches(CAUSE).count(), 1);
    started.close_now().await.into_result().er_test()?;

    Ok(())
}

#[tokio::test]
async fn cancelled_startup() -> ErTest {
    let (entered, opening) = tokio::sync::oneshot::channel();
    let (hold, waiting) = tokio::sync::oneshot::channel::<()>();
    let (closed, callback) = tokio::sync::oneshot::channel();
    let parent = crate::support::runner_app().await;
    let mut started = Box::pin(aktor::aktor_runner(
        &parent,
        aktor::AktorRunnerSetup {
            start: async |runner| {
                runner
                    .start(
                        AktorNew {
                            name: "pending".into(),
                            kind: AktorKind::TokioThread(AktorStuck::Leave),
                            start: aktor::AktorStart::Ready(async move || {
                                entered.send(()).unwrap();
                                waiting.await.unwrap();
                            }),
                            end: (),
                        },
                        (),
                    )
                    .await
            },
            grace: Duration::from_secs(10),
            on_close: move |_| closed.send(()).unwrap(),
        },
    ));

    tokio::select! {
        _ = &mut started => panic!("the pending start finished"),
        entered = opening => entered.er_test()?,
    }
    drop(started);
    tokio::time::timeout(Duration::from_secs(2), callback).await??;
    assert!(hold.is_closed());
    parent.close_now().await.into_result().er_test()?;
    Ok(())
}

#[cfg(feature = "testing")]
#[tokio::test]
async fn startup() -> ErTest {
    for fail in [false, true] {
        let (hook_count, hooks) = tokio::sync::oneshot::channel();
        let cleaned = Arc::new(AtomicBool::new(false));
        let cleanup = cleaned.clone();
        let setup = aktor::AktorStart::Ready(async || 0usize);
        let cleanup = move |_| {
            cleanup.store(true, Ordering::SeqCst);
        };
        let started = aktor_main(AktorMainSetup {
            start: async |app| {
                app.start(
                    AktorNew {
                        name: "database".into(),
                        kind: AktorKind::TokioThread(AktorStuck::Kill),
                        start: setup,
                        end: cleanup,
                    },
                    (),
                )
                .await
            },
            on_close: move |_| {
                hook_count.send(()).unwrap();
            },
            grace: aktor::AktorGrace {
                duration: Duration::from_secs(1),
                process: aktor::AktorProcess::KeepRunning,
            },
        })
        .await
        .er_test()?;
        let completed: aktor::AktorClosed = started.wait_until_closed();
        let closing = started.wait_until_closed();
        let database = started.clone();
        let caller_closed = database.wait_until_closed();
        let kill = started;
        let started = Arc::new(Notify::new());
        let caller_started = started.clone();
        let caller = tokio::spawn(async move {
            tokio::select! {
                biased;
                _ = caller_closed => {},
                _ = async {
                    let result = call(&database, async |_| Err::<(), _>("query failed")).await;
                    assert_eq!(result, Err("query failed"));

                    if fail {
                        caller_started.notify_one();
                        call(&database, async |_| -> () { panic!("storage died") }).await;
                        panic!("lost call answered");
                    } else {
                        caller_started.notify_one();
                        core::future::pending::<()>().await;
                    }
                } => {},
            }
        });

        started.notified().await;

        if !fail {
            kill.close_now();
        }

        let report = tokio::time::timeout(Duration::from_secs(2), closing)
            .await
            .er_test()?;

        tokio::time::timeout(Duration::from_secs(2), caller)
            .await
            .er_test()?
            .er_test()?;
        assert!(cleaned.load(Ordering::SeqCst));
        tokio::time::timeout(Duration::from_secs(1), hooks)
            .await?
            .er_test()?;
        assert_eq!(report.failed(), fail);
        assert_eq!(completed.await.failed(), fail);

        if fail {
            assert!(report.to_string().contains("storage died"));
        }
    }

    Ok(())
}

#[tokio::test]
async fn default_group() -> ErTest {
    let actors = start(AktorNew {
        name: "counter".into(),
        kind: AktorKind::TokioThread(AktorStuck::Kill),
        start: aktor::AktorStart::Ready(async move || 17usize),
        end: (),
    })
    .await;
    let closing = actors.wait_until_closed();
    let shutdown = actors.close_now();
    drop(actors);

    closing.await.into_result().er_test()?;
    shutdown.await.into_result().er_test()?;

    Ok(())
}

#[tokio::test]
async fn failed_start_skips_shutdown() -> ErTest {
    let (sent, received) = tokio::sync::oneshot::channel();
    let started = aktor_main(AktorMainSetup {
        start: async |app| {
            app.start(
                AktorNew {
                    name: "database".into(),
                    kind: AktorKind::TokioTask {
                        stuck: AktorStuck::Leave,
                        runtime: tokio::runtime::Handle::current(),
                    },
                    start: aktor::AktorStart::Try(async || {
                        Err::<(), _>(((), String::from("open refused")))
                    }),
                    end: (),
                },
                (),
            )
            .await
        },
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(1),
            process: aktor::AktorProcess::KeepRunning,
        },
        on_close: move |_| sent.send(()).unwrap(),
    });
    let (_, report) = er_assert_err!(started.await);
    assert_eq!(report.matches("open refused").count(), 1);
    assert!(received.await.is_err());
    Ok(())
}

#[tokio::test]
async fn cancel_after_acquire() -> ErTest {
    use futures_util::{FutureExt, future::Either};

    let main = start(support::thread_actor(7_usize, 1)).await;

    for (runner, close_main_first) in [(false, false), (true, false), (true, true)] {
        let (acquired, held) = tokio::sync::oneshot::channel();
        let (ending, ended) = tokio::sync::oneshot::channel();
        let (reported, closed) = tokio::sync::oneshot::channel();
        let database = AktorNew {
            name: "database".into(),
            kind: AktorKind::TokioThread(AktorStuck::Leave),
            start: aktor::AktorStart::Ready(async || {
                rusqlite::Connection::open_in_memory().unwrap()
            }),
            end: move |db: rusqlite::Connection| {
                db.close().unwrap();
                ending.send(()).unwrap();
                Err(((), String::from("database close failed")))
            },
        };
        let waiting = AktorNew {
            name: "waiting".into(),
            kind: AktorKind::TokioTask {
                stuck: AktorStuck::Leave,
                runtime: tokio::runtime::Handle::current(),
            },
            start: aktor::AktorStart::Ready(async move || {
                acquired.send(()).unwrap();
                core::future::pending::<()>().await
            }),
            end: (),
        };
        let grace = Duration::from_secs(1);
        let shutdown = move |report: aktor::AktorShutdownReport| reported.send(report).unwrap();
        let mut starting = Box::pin(if runner {
            Either::Left(
                aktor::aktor_runner(
                    &main,
                    aktor::AktorRunnerSetup {
                        start: async |runner| -> Result<(), (Infallible, String)> {
                            runner.start(database, ()).await;
                            runner.start(waiting, ()).await;

                            Ok(())
                        },
                        grace,
                        on_close: shutdown,
                    },
                )
                .map(drop),
            )
        } else {
            Either::Right(
                aktor_main(AktorMainSetup {
                    start: async |app| -> Result<(), (Infallible, String)> {
                        app.start(database, ()).await;
                        app.start(waiting, ()).await;

                        Ok(())
                    },
                    grace: aktor::AktorGrace {
                        duration: grace,
                        process: aktor::AktorProcess::KeepRunning,
                    },
                    on_close: shutdown,
                })
                .map(drop),
            )
        });

        tokio::select! {
            _ = &mut starting => panic!("the waiting start finished"),
            held = tokio::time::timeout(Duration::from_secs(3), held) => held??,
        }
        if close_main_first {
            main.close_now();
            tokio::time::timeout(Duration::from_secs(3), ended).await??;
            drop(starting);
        } else {
            drop(starting);
            tokio::time::timeout(Duration::from_secs(3), ended).await??;
        }
        let report = tokio::time::timeout(Duration::from_secs(3), closed).await??;
        assert_eq!(
            report.to_string().matches("database close failed").count(),
            1
        );
        if runner && !close_main_first {
            assert_eq!(call(&main, async |value| *value).await, 7);
        }
    }

    let report = tokio::time::timeout(Duration::from_secs(5), main.wait_until_closed()).await?;
    assert!(!report.failed(), "{report}");
    Ok(())
}

#[tokio::test]
async fn stop_during_registration() -> ErTest {
    use aktor::setup::closures::EachHook;
    use aktor::{AktorHooks, AktorOperation};

    struct Stop(aktor::AktorMain<()>);

    impl EachHook<dyn FnMut(&mut (), AktorOperation) + Send> for Stop {
        fn boxed(self) -> Option<Box<dyn FnMut(&mut (), AktorOperation) + Send>> {
            self.0.close_now();
            None
        }
    }

    let main = aktor_main(AktorMainSetup {
        start: async |_| {},
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(1),
            process: aktor::AktorProcess::KeepRunning,
        },
    })
    .await
    .er_test()?;

    let racing = AktorNew {
        name: "racing".into(),
        kind: AktorKind::TokioThread(AktorStuck::Leave),
        start: aktor::AktorStart::Ready(async || ()),
        end: |_: ()| {},
    }
    .hooks(AktorHooks {
        before_each: Stop(main.clone()),
        after_each: (),
        intervals: Vec::new(),
    });
    let start = aktor::aktor_runner(
        &main,
        aktor::AktorRunnerSetup {
            start: async |runner| {
                let (racing, _) = tokio::join!(
                    runner.start(racing, ()),
                    runner.start(support::thread_actor((), 1), ()),
                );
                racing
            },
            grace: Duration::from_secs(1),
            on_close: |_| {},
        },
    );

    let (error, _) = er_assert_err!(start.await);
    assert!(matches!(error, aktor::AktorStartError::Failed));
    Ok(())
}
