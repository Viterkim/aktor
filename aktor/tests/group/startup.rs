use super::*;
use er::*;

#[tokio::test]
async fn eager_start() -> ErTest {
    let (entered, entry) = tokio::sync::oneshot::channel();
    let starting = aktor_start(AktorSetup {
        actors: AktorNew {
            name: "notes".into(),
            kind: AktorKind::TokioThread(AktorStuck::Kill),
            start: aktor::AktorStart::Ready(async move || entered.send(()).unwrap()),
            end: (),
            hooks: AktorHooks::NONE,
            capacity: 1,
        },
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(2),
            stuck: aktor::AktorGroupStuck::KeepRunning,
        },
    });

    tokio::time::timeout(Duration::from_secs(2), entry)
        .await?
        .er_test()?;
    let (app, _) = starting.await.er_test()?;

    app.close_now();
    app.wait_until_closed().await.into_result().er_test()
}

#[cfg(feature = "std_thread")]
#[test]
fn mixed_group_runtime() -> ErTest {
    use aktor::{AktorHooks, AktorKind, AktorNew, AktorSetup, AktorStuck, aktor_start};

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .er_test()?;
    let actors = runtime.block_on(async {
        let actors = aktor_start(AktorSetup {
            actors: (
                AktorNew {
                    name: "standard".into(),
                    kind: AktorKind::StdThread(AktorStuck::Kill),
                    start: aktor::AktorStart::Ready(async || ()),
                    end: (),
                    hooks: AktorHooks::NONE,
                    capacity: 1,
                },
                AktorNew {
                    name: "tokio".into(),
                    kind: AktorKind::TokioThread(AktorStuck::Kill),
                    start: aktor::AktorStart::Ready(async || ()),
                    end: (),
                    hooks: AktorHooks::NONE,
                    capacity: 1,
                },
            ),
            on_close: |_| {},
            grace: aktor::AktorGrace {
                duration: Duration::from_secs(1),
                stuck: aktor::AktorGroupStuck::KeepRunning,
            },
        });

        let (actors, _) = actors.await.er_test()?;
        ErTest::Ok(actors)
    })?;

    drop(runtime);

    actors.close_now();
    assert!(!aktor::executor::block_on(actors.wait_until_closed()).failed());

    Ok(())
}

#[tokio::test]
async fn startup_failure() -> ErTest {
    use aktor::{
        AktorApp, AktorRunnerActors, AktorRunnerSetup, AktorShutdownOutput, AktorShutdownReport,
        AktorStartError, aktor_run,
    };

    async fn run<A, Path, F, O, Mode>(
        app: &impl AktorApp,
        setup: AktorRunnerSetup<A, F, O>,
    ) -> Result<AktorShutdownReport, (AktorStartError<A::Error>, String)>
    where
        A: AktorRunnerActors<Path>,
        F: FnOnce(AktorShutdownReport) -> O + Send + 'static,
        O: AktorShutdownOutput<Mode, Future: Send + 'static>,
    {
        let (runner, _) = aktor_run(app, setup).await?;

        runner.close_now();
        Ok(runner.wait_until_closed().await)
    }

    const CAUSE: &str = "setup went wrong @ aktor/src/report.rs:1:2";

    let cleaned = Arc::new(AtomicBool::new(false));
    let closed = cleaned.clone();
    let started = aktor_start(AktorSetup {
        actors: AktorNew {
            name: "opened resource".into(),
            kind: AktorKind::TokioThread(AktorStuck::Kill),
            start: aktor::AktorStart::Ready(async || ()),
            end: move |_| {
                closed.store(true, Ordering::SeqCst);
            },
            hooks: AktorHooks::NONE,
            capacity: 1,
        },
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(1),
            stuck: aktor::AktorGroupStuck::KeepRunning,
        },
    });
    let (started, _) = started.await.er_test()?;

    let attempt = run(
        &started,
        AktorRunnerSetup {
            actors: aktor::AktorNew {
                name: "failed setup".into(),
                kind: AktorKind::TokioThread(aktor::AktorStuck::Leave),
                start: aktor::AktorStart::Try(async || Err::<(), _>(((), String::from(CAUSE)))),
                end: |_| (),
                hooks: AktorHooks::NONE,
                capacity: 1,
            },
            grace: Duration::from_secs(1),
            on_close: async |_| {},
        },
    );
    let (_, report) = er_assert_err!(attempt.await);
    assert!(!cleaned.load(Ordering::SeqCst));

    assert_eq!(report.matches(CAUSE).count(), 1);
    assert_eq!(report.matches("aktor/src/").count(), 1, "{report}");
    started.close_now();
    assert!(!started.wait_until_closed().await.failed());

    Ok(())
}

#[tokio::test]
async fn cancelled_startup() -> ErTest {
    let (entered, opening) = tokio::sync::oneshot::channel();
    let (hold, waiting) = tokio::sync::oneshot::channel::<()>();
    let (closed, callback) = tokio::sync::oneshot::channel();
    let parent = crate::support::runner_app().await;
    let started = aktor::aktor_run(
        &parent,
        aktor::AktorRunnerSetup {
            actors: AktorNew {
                name: "pending".into(),
                kind: AktorKind::TokioThread(AktorStuck::Leave),
                start: aktor::AktorStart::Ready(async move || {
                    entered.send(()).unwrap();
                    waiting.await.unwrap();
                }),
                end: (),
                hooks: AktorHooks::NONE,
                capacity: 1,
            },
            grace: Duration::from_secs(10),
            on_close: move |_| closed.send(()).unwrap(),
        },
    );

    opening.await.er_test()?;
    drop(started);
    tokio::time::timeout(Duration::from_secs(2), callback).await??;
    assert!(hold.is_closed());
    parent.close_now();
    parent.wait_until_closed().await.into_result().er_test()?;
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
        let started = aktor_start(AktorSetup {
            actors: AktorNew {
                name: "database".into(),
                kind: AktorKind::TokioThread(AktorStuck::Kill),
                start: setup,
                end: cleanup,
                hooks: AktorHooks::NONE,
                capacity: 32,
            },
            on_close: move |_| {
                hook_count.send(()).unwrap();
            },
            grace: aktor::AktorGrace {
                duration: Duration::from_secs(1),
                stuck: aktor::AktorGroupStuck::KeepRunning,
            },
        });
        let (started, _) = started.await.er_test()?;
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
    let actors = aktor_start(AktorSetup {
        actors: AktorNew {
            name: "counter".into(),
            kind: AktorKind::TokioThread(AktorStuck::Kill),
            start: aktor::AktorStart::Ready(async move || 17usize),
            end: (),
            hooks: AktorHooks::NONE,
            capacity: 32,
        },
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(1),
            stuck: aktor::AktorGroupStuck::KeepRunning,
        },
    });
    let (actors, _) = actors.await.er_test()?;
    let closing = actors.wait_until_closed();
    actors.close_now();
    let shutdown = actors.wait_until_closed();

    closing.await.into_result().er_test()?;
    shutdown.await.into_result().er_test()?;

    Ok(())
}

#[tokio::test]
async fn startup_rollback() -> ErTest {
    let (hook, hooks) = tokio::sync::oneshot::channel();
    let cleaned = Arc::new(AtomicBool::new(false));
    let cleanup = cleaned.clone();
    let started = aktor_start(AktorSetup {
        actors: AktorNew {
            name: "audio".into(),
            kind: AktorKind::TokioThread(AktorStuck::Kill),
            start: aktor::AktorStart::Ready(async || ()),
            end: move |_| {
                cleanup.store(true, Ordering::SeqCst);
                Err(((), String::from("audio cleanup failed")))
            },
            hooks: AktorHooks::NONE,
            capacity: 32,
        },
        on_close: move |_| {
            hook.send(()).unwrap();
        },
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(1),
            stuck: aktor::AktorGroupStuck::KeepRunning,
        },
    });
    let (started, _) = started.await.er_test()?;
    let owner = started;
    let started = owner.clone();
    let startup = tokio::spawn(async move {
        let attempt = aktor::aktor_run(
            &started,
            aktor::AktorRunnerSetup {
                actors: aktor::AktorNew {
                    name: "storage".into(),
                    kind: AktorKind::TokioThread(aktor::AktorStuck::Leave),
                    start: aktor::AktorStart::Try(async || {
                        Err::<(), _>(((), String::from("could not open")))
                    }),
                    end: |_| (),
                    hooks: AktorHooks::NONE,
                    capacity: 32,
                },
                grace: Duration::from_secs(1),
                on_close: |_| {},
            },
        );
        ErTest::Ok(er_assert_err!(attempt.await).1)
    });

    let diagnostics = tokio::time::timeout(Duration::from_secs(2), startup).await???;

    assert_eq!(diagnostics.matches("could not open").count(), 1);
    assert!(!cleaned.load(Ordering::SeqCst));
    owner.close_now();
    let report = owner.wait_until_closed().await;
    assert!(report.to_string().contains("audio cleanup failed"));

    assert!(cleaned.load(Ordering::SeqCst));
    tokio::time::timeout(Duration::from_secs(1), hooks)
        .await?
        .er_test()?;

    Ok(())
}

#[tokio::test]
async fn failed_start_skips_shutdown() -> ErTest {
    let (sent, received) = tokio::sync::oneshot::channel();
    let started = aktor_start(AktorSetup {
        actors: AktorNew {
            name: "database".into(),
            kind: AktorKind::TokioTask {
                stuck: AktorStuck::Leave,
                runtime: tokio::runtime::Handle::current(),
            },
            start: aktor::AktorStart::Try(async || {
                Err::<(), _>(((), String::from("open refused")))
            }),
            end: (),
            hooks: AktorHooks::NONE,
            capacity: 1,
        },
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(1),
            stuck: aktor::AktorGroupStuck::KeepRunning,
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
    cancel_start(true).await
}

#[tokio::test]
async fn abandoned_runner_leaves_main_alive() -> ErTest {
    cancel_start(false).await
}

async fn cancel_start(close_main_first: bool) -> ErTest {
    let (main, _) = aktor_start(AktorSetup {
        actors: support::thread_actor(7_usize, 1),
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: Duration::from_millis(100),
            stuck: aktor::AktorGroupStuck::KeepRunning,
        },
    })
    .await
    .er_test()?;
    for runner in [false, true] {
        let (acquired, held) = tokio::sync::oneshot::channel();
        let (ending, ended) = tokio::sync::oneshot::channel();
        let (reported, closed) = tokio::sync::oneshot::channel();
        let actors = (
            aktor::AktorNew {
                name: "database".into(),
                kind: aktor::AktorKind::TokioThread(aktor::AktorStuck::Leave),
                capacity: 1,
                start: aktor::AktorStart::Ready(async move || {
                    let db = rusqlite::Connection::open_in_memory().unwrap();
                    acquired.send(()).unwrap();
                    db
                }),
                end: move |db: rusqlite::Connection| {
                    db.close().unwrap();
                    ending.send(()).unwrap();
                    Err(((), String::from("database close failed")))
                },
                hooks: aktor::AktorHooks::NONE,
            },
            aktor::AktorNew {
                name: "waiting".into(),
                kind: aktor::AktorKind::TokioTask {
                    stuck: aktor::AktorStuck::Leave,
                    runtime: tokio::runtime::Handle::current(),
                },
                capacity: 1,
                start: aktor::AktorStart::Ready(core::future::pending::<()>),
                end: (),
                hooks: aktor::AktorHooks::NONE,
            },
        );
        let grace = Duration::from_secs(1);
        let shutdown = move |report: aktor::AktorShutdownReport| reported.send(report).unwrap();
        let starting = if runner {
            futures_util::future::Either::Left(aktor::aktor_run(
                &main,
                aktor::AktorRunnerSetup {
                    actors,
                    grace,
                    on_close: shutdown,
                },
            ))
        } else {
            futures_util::future::Either::Right(aktor_start(AktorSetup {
                actors,
                grace: aktor::AktorGrace {
                    duration: grace,
                    stuck: aktor::AktorGroupStuck::KeepRunning,
                },
                on_close: shutdown,
            }))
        };

        tokio::time::timeout(Duration::from_secs(3), held).await??;
        if runner && close_main_first {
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
    }
    if !close_main_first {
        assert_eq!(call(&main, async |value| *value).await, 7);
        main.close_now();
    }

    let report = tokio::time::timeout(Duration::from_secs(3), main.wait_until_closed()).await?;
    assert!(!report.failed(), "{report}");
    Ok(())
}

#[tokio::test]
async fn stop_during_registration() -> ErTest {
    use aktor::operation::Operation;
    use aktor::setup::closures::EachHook;

    struct Stop(aktor::AktorStarted<()>);

    impl EachHook<dyn FnMut(&mut (), Operation) + Send> for Stop {
        fn boxed(self) -> Option<Box<dyn FnMut(&mut (), Operation) + Send>> {
            self.0.close_now();
            None
        }
    }

    let (main, _) = aktor_start(AktorSetup {
        actors: (),
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(1),
            stuck: aktor::AktorGroupStuck::KeepRunning,
        },
    })
    .await
    .er_test()?;

    let start = aktor::aktor_run(
        &main,
        aktor::AktorRunnerSetup {
            actors: (
                aktor::AktorNew {
                    name: "racing".into(),
                    kind: AktorKind::TokioThread(aktor::AktorStuck::Leave),
                    start: aktor::AktorStart::Ready(async || ()),
                    end: |_: ()| {},
                    capacity: 1,
                    hooks: AktorHooks {
                        before_each: Stop(main.clone()),
                        after_each: (),
                        intervals: Vec::new(),
                    },
                },
                aktor::AktorNew {
                    name: "sibling".into(),
                    kind: AktorKind::TokioThread(aktor::AktorStuck::Leave),
                    start: aktor::AktorStart::Ready(async || ()),
                    end: (),
                    hooks: AktorHooks::NONE,
                    capacity: 1,
                },
            ),
            grace: Duration::from_secs(1),
            on_close: |_| {},
        },
    );

    let (error, _) = er_assert_err!(start.await);
    assert!(matches!(error, aktor::AktorStartError::Failed));
    Ok(())
}

#[tokio::test]
async fn failed_dependency_never_starts_writer() -> ErTest {
    use aktor::{AktorBranch, AktorGrace, AktorGroupStuck, AktorStart, AktorStartError, AktorTask};

    let (release, wait) = tokio::sync::oneshot::channel();
    let (started, independent) = tokio::sync::oneshot::channel();
    let writer_ran = Arc::new(AtomicBool::new(false));
    let ran = writer_ran.clone();

    let setup = aktor_start(AktorSetup {
        actors: (
            AktorNew {
                name: "database".into(),
                kind: AktorKind::TokioTask {
                    stuck: AktorStuck::Leave,
                    runtime: tokio::runtime::Handle::current(),
                },
                start: AktorStart::Try(async move || {
                    wait.await.unwrap();
                    Err::<usize, _>((7u8, String::from("database refused startup")))
                }),
                end: (),
                capacity: 1,
                hooks: AktorHooks::NONE,
            },
            AktorNew {
                name: "writer".into(),
                kind: AktorKind::TokioTask {
                    stuck: AktorStuck::Leave,
                    runtime: tokio::runtime::Handle::current(),
                },
                start: AktorStart::Ready(async move |_: AktorTask<usize>| {
                    ran.store(true, Ordering::Release);
                    core::future::pending::<()>().await;
                }),
                end: (),
                capacity: 1,
                hooks: AktorHooks::NONE,
            },
            AktorNew {
                name: "independent".into(),
                kind: AktorKind::TokioThread(AktorStuck::Kill),
                start: AktorStart::Ready(async move || started.send(()).unwrap()),
                end: (),
                capacity: 1,
                hooks: AktorHooks::NONE,
            },
        ),
        grace: AktorGrace {
            duration: Duration::from_secs(10),
            stuck: AktorGroupStuck::KeepRunning,
        },
        on_close: |_| {},
    });

    tokio::time::timeout(Duration::from_secs(2), independent)
        .await
        .er_test()?
        .er_test()?;
    tokio::task::yield_now().await;
    release.send(()).er_test()?;
    let (reason, report) =
        er_assert_err!(tokio::time::timeout(Duration::from_secs(2), setup).await?);
    assert!(
        matches!(
            reason,
            AktorStartError::Initializer {
                error: AktorBranch::First(7)
            }
        ),
        "{report}"
    );
    assert!(!writer_ran.load(Ordering::Acquire));

    Ok(())
}
