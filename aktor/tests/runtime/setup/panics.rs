use super::*;
use std::time::Duration;
#[cfg(feature = "std_thread")]
use std::{
    error::Error,
    fmt,
    sync::atomic::{AtomicUsize, Ordering},
};

struct BrokenValue;
impl Drop for BrokenValue {
    fn drop(&mut self) {
        panic!("value drop");
    }
}

#[aktor(latest)]
async fn echo_value(_: &mut (), value: BrokenValue) -> BrokenValue {
    value
}

#[tokio::test]
async fn hook_and_value_panic() -> ErTest {
    if std::env::var_os("AKTOR_TEST_CASE").is_none() {
        let output = crate::support::run_test("setup::panics::hook_and_value_panic", "hooks");
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        return Ok(());
    }

    for before in [true, false] {
        for latest in [true, false] {
            macro_rules! run {
                ($kind:expr) => {{
                    let (app, _) = aktor_start(AktorSetup {
                        actors: AktorNew {
                            name: "hook".into(),
                            kind: $kind,
                            start: AktorStart::Ready(async || ()),
                            end: (),
                            hooks: AktorHooks {
                                before_each: move |_: &mut (), _| {
                                    if before {
                                        panic!("hook failed");
                                    }
                                },
                                after_each: move |_: &mut (), _| {
                                    if !before {
                                        panic!("hook failed");
                                    }
                                },
                                intervals: vec![],
                            },
                            capacity: 1,
                        },
                        on_close: |_| {},
                        grace: AktorGrace {
                            duration: Duration::from_secs(2),
                            stuck: AktorGroupStuck::KeepRunning,
                        },
                    })
                    .await
                    .er_test()?;

                    let call = echo_value(&app, BrokenValue);
                    let _session = if latest {
                        Some(call.latest())
                    } else {
                        drop(call.send().await);
                        None
                    };

                    let report = app.wait_until_closed().await.to_string();
                    assert!(
                        report.contains("hook failed") && report.contains("value drop"),
                        "{report}"
                    );
                }};
            }

            run!(AktorKind::TokioThread(AktorStuck::Kill));
            run!(AktorKind::TokioTask {
                stuck: AktorStuck::Kill,
                runtime: tokio::runtime::Handle::current(),
            });
        }
    }

    Ok(())
}

#[cfg(feature = "std_thread")]
#[derive(Debug)]
struct FormatPanic(bool);

#[cfg(feature = "std_thread")]
impl fmt::Display for FormatPanic {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.0 {
            f.write_str("source panic context")
        } else {
            panic!("rollback panic sentinel");
        }
    }
}

#[cfg(feature = "std_thread")]
impl Error for FormatPanic {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        if self.0 {
            panic!("source panic sentinel");
        }

        None
    }
}

#[cfg(feature = "std_thread")]
#[aktor]
async fn fail_operation(_: &u32) {
    panic!("primary operation sentinel");
}

#[cfg(all(feature = "std_thread", feature = "local"))]
#[tokio::test]
async fn local_late_cleanup() -> ErTest {
    let local = tokio::task::LocalSet::new();
    local.run_until(async {
        let original = Rc::new(Cell::new(7));
        let cleanup = original.clone();
        let (app, _) = aktor_start(AktorSetup {
            actors: AktorNew {
                name: "writer".into(),
                kind: AktorKind::TokioLocal(&local),
                start: AktorStart::Ready(async || 0_u32),
                end: async move |_| Err::<(), _>((cleanup, String::from("late flush"))),
                hooks: AktorHooks::NONE,
                capacity: 1,
            },
            on_close: |_| {},
            grace: aktor::AktorGrace { duration: Duration::from_secs(1), stuck: AktorGroupStuck::KeepRunning },
        }).await.er_test()?;
        let completion = (*app).completion();
        fail_operation(&app).cast().await.er_test()?;
        let report = app.wait_until_closed().await;
        let evidence = report.to_string();
        assert_eq!(evidence.matches("primary operation sentinel").count(), 1);
        assert_eq!(evidence.matches("late flush").count(), 1);
        let (error, _) = (&completion).await.unwrap_err();
        assert!(error.later.iter().any(|later| matches!(later.as_ref(), local::OwnerError::Cleanup(value) if Rc::ptr_eq(value, &original))));
        Ok(())
    }).await
}

#[cfg(feature = "local")]
#[tokio::test]
async fn local_job_drop() -> ErTest {
    struct Broken;
    impl core::future::Future for Broken {
        type Output = ();
        fn poll(
            self: core::pin::Pin<&mut Self>,
            _: &mut core::task::Context<'_>,
        ) -> core::task::Poll<()> {
            panic!("job poll failed");
        }
    }
    impl Drop for Broken {
        fn drop(&mut self) {
            panic!("job drop failed");
        }
    }

    let local = tokio::task::LocalSet::new();
    local
        .run_until(async {
            let (app, _) = aktor_start(AktorSetup {
                actors: AktorNew {
                    name: "writer".into(),
                    kind: AktorKind::TokioLocal(&local),
                    start: AktorStart::Ready(async || ()),
                    end: (),
                    hooks: AktorHooks::NONE,
                    capacity: 1,
                },
                on_close: |_| {},
                grace: aktor::AktorGrace {
                    duration: Duration::from_secs(1),
                    stuck: AktorGroupStuck::KeepRunning,
                },
            })
            .await
            .er_test()?;
            app.spawn(Broken, AktorJob::FinishBeforeEnd);
            let report = app.wait_until_closed().await;
            let evidence = report.to_string();
            assert_eq!(evidence.matches("job poll failed").count(), 1);
            assert_eq!(evidence.matches("job drop failed").count(), 1);
            Ok(())
        })
        .await
}

#[cfg(feature = "std_thread")]
#[tokio::test]
async fn native_cleanup_primary() -> ErTest {
    struct Hook;
    impl Drop for Hook {
        fn drop(&mut self) {
            panic!("hook drop died");
        }
    }

    for standard in [false, true] {
        let hook = Hook;

        macro_rules! actor {
            ($kind:expr) => {
                AktorNew {
                    name: "failed cleanup".into(),
                    kind: $kind(AktorStuck::Kill),
                    start: aktor::AktorStart::Ready(async || ()),
                    end: async |_| Err::<(), _>(((), String::from("cleanup refused"))),
                    hooks: AktorHooks {
                        intervals: vec![],
                        before_each: move |_: &mut (), _| {
                            let _retained = &hook;
                        },
                        after_each: (),
                    },
                    capacity: 32,
                }
            };
        }

        let group = if standard {
            aktor_start(AktorSetup {
                actors: actor!(AktorKind::StdThread),
                on_close: |_| {},
                grace: aktor::AktorGrace {
                    duration: Duration::from_secs(5),
                    stuck: aktor::AktorGroupStuck::KeepRunning,
                },
            })
        } else {
            aktor_start(AktorSetup {
                actors: actor!(AktorKind::TokioThread),
                on_close: |_| {},
                grace: aktor::AktorGrace {
                    duration: Duration::from_secs(5),
                    stuck: aktor::AktorGroupStuck::KeepRunning,
                },
            })
        };
        let (group, _) = group.await.er_test()?;

        group.close_now();
        let report = group.wait_until_closed().await;

        assert!(report.to_string().contains("hook drop died"));
    }

    Ok(())
}

#[cfg(feature = "std_thread")]
#[tokio::test]
async fn native() -> ErTest {
    let mut missing = Vec::new();

    for standard in [false, true] {
        let cleaned = Arc::new(AtomicUsize::new(0));
        let count = cleaned.clone();
        let end = move |_| -> () {
            count.fetch_add(1, Ordering::SeqCst);
            panic!("secondary cleanup sentinel");
        };
        let start = aktor::AktorStart::Ready(async || 0u32);
        macro_rules! launch {
            ($kind:expr) => {
                aktor_start(AktorSetup {
                    actors: AktorNew {
                        name: "failed operation".into(),
                        kind: $kind(AktorStuck::Kill),
                        start,
                        end,
                        hooks: AktorHooks::NONE,
                        capacity: 32,
                    },
                    on_close: |_| {},
                    grace: aktor::AktorGrace {
                        duration: Duration::from_secs(5),
                        stuck: aktor::AktorGroupStuck::KeepRunning,
                    },
                })
            };
        }
        let started = if standard {
            launch!(AktorKind::StdThread)
        } else {
            launch!(AktorKind::TokioThread)
        };
        let (started, _) = started.await.er_test()?;
        let completion = started.wait_until_closed();
        let actor = &started;
        fail_operation(actor).cast().await;
        let report = tokio::time::timeout(Duration::from_secs(3), completion)
            .await
            .er_test()?;

        assert_eq!(cleaned.load(Ordering::SeqCst), 1);
        assert_eq!(
            report
                .to_string()
                .matches("primary operation sentinel")
                .count(),
            1
        );
        assert!(report.to_string().contains("primary operation sentinel"));
        if !report.to_string().contains("secondary cleanup sentinel") {
            missing.push(format!(
                "standard={standard}: missing secondary cleanup panic"
            ));
        }
        let cleaned = Arc::new(AtomicUsize::new(0));
        let count = cleaned.clone();
        let (acquired, ready) = tokio::sync::oneshot::channel();
        macro_rules! rollback {
            ($kind:expr) => {
                aktor_start(AktorSetup {
                    actors: (
                        AktorNew {
                            name: "ready".into(),
                            kind: $kind(AktorStuck::Kill),
                            start: aktor::AktorStart::Ready(async move || {
                                acquired.send(()).unwrap()
                            }),
                            end: async move |_| {
                                count.fetch_add(1, Ordering::SeqCst);
                                Err(((), format!("{}", FormatPanic(false))))
                            },
                            hooks: AktorHooks::NONE,
                            capacity: 32,
                        },
                        AktorNew {
                            name: "failed setup".into(),
                            kind: $kind(AktorStuck::Kill),
                            start: aktor::AktorStart::Try(async move || {
                                ready.await.unwrap();
                                Err::<(), _>(((), format!("{}", FormatPanic(false))))
                            }),
                            end: (),
                            hooks: AktorHooks::NONE,
                            capacity: 32,
                        },
                    ),
                    on_close: |_| {},
                    grace: aktor::AktorGrace {
                        duration: Duration::from_secs(5),
                        stuck: aktor::AktorGroupStuck::KeepRunning,
                    },
                })
            };
        }
        let attempt = if standard {
            rollback!(AktorKind::StdThread)
        } else {
            rollback!(AktorKind::TokioThread)
        };
        let (error, error_report) = er_assert_err!(attempt.await);
        let printed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            (error_report.clone(), format!("{error:?}"))
        }))
        .expect("public startup formatting panicked");
        assert!(matches!(error, AktorStartError::Failed));
        assert!(printed.0.contains("failed setup"));
        assert_eq!(printed.0.matches("rollback panic sentinel").count(), 2);

        assert_eq!(cleaned.load(Ordering::SeqCst), 1);
        assert!(
            printed
                .0
                .lines()
                .any(|line| line.contains(r#"name: "ready""#) && line.contains("AktorPhase::End")),
            "{}",
            printed.0
        );
    }

    for source in [false, true] {
        let attempt = aktor_start(AktorSetup {
            actors: AktorNew {
                name: "hostile startup".into(),
                kind: AktorKind::TokioThread(AktorStuck::Kill),
                start: aktor::AktorStart::Try(async move || {
                    let error = FormatPanic(source);
                    error.source();
                    Err::<(), _>(((), format!("{error}")))
                }),
                end: (),
                hooks: AktorHooks::NONE,
                capacity: 32,
            },
            on_close: |_| {},
            grace: aktor::AktorGrace {
                duration: Duration::from_secs(5),
                stuck: aktor::AktorGroupStuck::KeepRunning,
            },
        });
        let (error, error_report) = er_assert_err!(attempt.await);
        let printed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            (error_report.clone(), format!("{error:?}"))
        }))
        .expect("public startup formatting panicked");

        assert!(matches!(error, AktorStartError::Failed));
        assert!(printed.0.contains("hostile startup"));
        let sentinel = if source {
            "source panic sentinel"
        } else {
            "rollback panic sentinel"
        };
        assert_eq!(printed.0.matches(sentinel).count(), 1);
    }

    assert!(missing.is_empty(), "{missing:?}");

    Ok(())
}

#[aktor]
async fn gated(_: &mut u32, entered: Arc<Notify>, release: Arc<Notify>, message: &'static str) {
    entered.notify_one();
    release.notified().await;
    panic!("{message}");
}

#[tokio::test]
async fn siblings() -> ErTest {
    let mut missing = Vec::new();

    macro_rules! check {
        ($kind:expr) => {{
            macro_rules! actor {
                ($name:expr) => {
                    AktorNew {
                        name: $name.into(),
                        kind: $kind,
                        start: aktor::AktorStart::Ready(async || 0u32),
                        end: (),
                        hooks: AktorHooks::NONE,
                        capacity: 32,
                    }
                };
            }
            let release_b = Arc::new(Notify::new());
            let closing = release_b.clone();
            let actors = aktor_start(AktorSetup {
                actors: (
                    actor!("first"),
                    actor!("later"),
                    AktorNew {
                        name: "close signal".into(),
                        kind: $kind,
                        start: aktor::AktorStart::Ready(async || ()),
                        end: move |()| closing.notify_one(),
                        capacity: 1,
                        hooks: AktorHooks::NONE,
                    },
                ),
                on_close: |_| {},
                grace: aktor::AktorGrace {
                    duration: Duration::from_secs(5),
                    stuck: aktor::AktorGroupStuck::KeepRunning,
                },
            });
            let (actors, _) = actors.await.unwrap();
            let entered_a = Arc::new(Notify::new());
            let entered_b = Arc::new(Notify::new());
            let release_a = Arc::new(Notify::new());
            let first = gated(
                &actors.0,
                entered_a.clone(),
                release_a.clone(),
                "first actor sentinel",
            )
            .send()
            .await;
            let later = gated(
                &actors.1,
                entered_b.clone(),
                release_b.clone(),
                "later actor sentinel",
            )
            .send()
            .await;

            tokio::time::timeout(Duration::from_secs(3), async {
                entered_a.notified().await;
                entered_b.notified().await;
                release_a.notify_one();
            })
            .await
            .unwrap();
            let report = tokio::time::timeout(Duration::from_secs(3), actors.wait_until_closed())
                .await
                .unwrap();

            assert!(report.to_string().contains("first actor sentinel"));
            assert_eq!(
                report.to_string().matches("first actor sentinel").count(),
                1
            );
            if !report.to_string().contains("later actor sentinel") {
                missing.push(stringify!($kind));
            }
            drop((first, later));
        }};
    }

    let executor = tokio::task::LocalSet::new();
    executor
        .run_until(async {
            check!(AktorKind::TokioTask {
                stuck: AktorStuck::Kill,
                runtime: tokio::runtime::Handle::current()
            });
            check!(AktorKind::TokioThread(AktorStuck::Kill));
            #[cfg(feature = "std_thread")]
            check!(AktorKind::StdThread(AktorStuck::Kill));
            #[cfg(feature = "local")]
            check!(AktorKind::TokioLocal(&executor));

            ErTest::Ok(())
        })
        .await?;

    assert!(missing.is_empty(), "{missing:?}");

    Ok(())
}

#[cfg(feature = "local")]
#[test]
fn closures() -> ErTest {
    if std::env::var("AKTOR_TEST_CASE").as_deref() != Ok("closure drops") {
        let output = support::run_test("setup::panics::closures", "closure drops");
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        return Ok(());
    }

    struct Broken(Rc<Cell<u32>>, u32, &'static str);
    impl Drop for Broken {
        fn drop(&mut self) {
            self.0.set(self.0.get() | self.1);
            panic!("{}", self.2);
        }
    }

    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .er_test()?;
    runtime.block_on(async {
        let (_, owner) = local::channel::<(), (), ()>(1).unwrap();
        let completion = owner.completion();
        let dropped = Rc::new(Cell::new(0));
        let cleanup = Broken(dropped.clone(), 1, "cleanup capture sentinel");
        let runner = Broken(dropped.clone(), 2, "runner capture sentinel");
        let error = er_assert_err!(
            owner
                .run_with_custom(
                    async || Err(((), "initialization refused".into())),
                    async move |_| {
                        std::hint::black_box(&cleanup);
                        Ok(())
                    },
                    async move |_: local::AktorInbox<'_, ()>| {
                        std::hint::black_box(&runner);
                        Ok(())
                    },
                )
                .await
        );

        assert!(matches!(error.0, local::OwnerError::Setup(_)));
        assert_eq!(dropped.get(), 3);
        let diagnostics = er_assert_err!((&completion).await).1;
        assert!(diagnostics.contains("cleanup capture sentinel"));
        assert!(diagnostics.contains("runner capture sentinel"));
        ErTest::Ok(())
    })?;

    Ok(())
}

#[tokio::test]
async fn cleanup_error_drop_panic_keeps_report() -> ErTest {
    struct DropPanicError;
    impl Drop for DropPanicError {
        fn drop(&mut self) {
            panic!("cleanup error drop sentinel");
        }
    }

    for is_task in [false, true] {
        let kind_name = if is_task { "task" } else { "thread" };
        let report = if is_task {
            let (app, _) = aktor_start(AktorSetup {
                actors: AktorNew {
                    name: kind_name.into(),
                    kind: AktorKind::TokioTask {
                        stuck: AktorStuck::Kill,
                        runtime: tokio::runtime::Handle::current(),
                    },
                    start: AktorStart::Ready(async || ()),
                    end: async |_| {
                        Err::<(), _>((DropPanicError, String::from("original cleanup sentinel")))
                    },
                    hooks: AktorHooks::NONE,
                    capacity: 1,
                },
                on_close: |_| {},
                grace: aktor::AktorGrace {
                    duration: Duration::from_secs(1),
                    stuck: AktorGroupStuck::KeepRunning,
                },
            })
            .await
            .er_test()?;

            app.close_now();
            app.wait_until_closed().await
        } else {
            let (app, _) = aktor_start(AktorSetup {
                actors: AktorNew {
                    name: kind_name.into(),
                    kind: AktorKind::TokioThread(AktorStuck::Kill),
                    start: AktorStart::Ready(async || ()),
                    end: async |_| {
                        Err::<(), _>((DropPanicError, String::from("original cleanup sentinel")))
                    },
                    hooks: AktorHooks::NONE,
                    capacity: 1,
                },
                on_close: |_| {},
                grace: aktor::AktorGrace {
                    duration: Duration::from_secs(1),
                    stuck: AktorGroupStuck::KeepRunning,
                },
            })
            .await
            .er_test()?;

            app.close_now();
            app.wait_until_closed().await
        };

        assert!(report.failed());
        let text = report.to_string();
        let original = text
            .find("original cleanup sentinel")
            .expect("missing original cleanup message");
        let drop_panic = text
            .find("cleanup error drop sentinel")
            .expect("missing cleanup error drop panic");
        assert!(original < drop_panic, "{text}");
    }

    Ok(())
}
