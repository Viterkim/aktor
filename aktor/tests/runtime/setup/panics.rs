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
                    let actor = AktorNew {
                        name: "hook".into(),
                        kind: $kind,
                        start: AktorStart::Ready(async || ()),
                        end: (),
                    }
                    .hooks(AktorHooks {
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
                    });

                    let app = aktor_main(main_setup(Duration::from_secs(2), async |app| {
                        app.start(actor, ()).await
                    }))
                    .await
                    .er_test()?;

                    let call = echo_value(&app, BrokenValue);
                    let _session = if latest {
                        Some(call.latest())
                    } else {
                        drop(call.push());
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
    local
        .run_until(async {
            let original = Rc::new(Cell::new(7));
            let cleanup = original.clone();
            let actor = AktorNew {
                name: "writer".into(),
                kind: AktorKind::TokioLocal { executor: &local },
                start: AktorStart::Ready(async || 0_u32),
                end: async move |_| Err::<(), _>((cleanup, String::from("late flush"))),
            };

            let app = aktor_main(main_setup(Duration::from_secs(1), async |app| {
                app.start(actor, ()).await
            }))
            .await
            .er_test()?;
            drop(fail_operation(&app).push());
            let report = app.wait_until_closed().await;
            let evidence = report.to_string();
            assert_eq!(evidence.matches("primary operation sentinel").count(), 1);
            assert_eq!(evidence.matches("late flush").count(), 1);
            Ok(())
        })
        .await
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
            let actor = AktorNew {
                name: "writer".into(),
                kind: AktorKind::TokioLocal { executor: &local },
                start: AktorStart::Ready(async || ()),
                end: (),
            };

            let app = aktor_main(main_setup(Duration::from_secs(1), async |app| {
                app.start(actor, ()).await
            }))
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
                }
                .hooks(AktorHooks {
                    intervals: vec![],
                    before_each: move |_: &mut (), _| {
                        let _retained = &hook;
                    },
                    after_each: (),
                })
            };
        }

        let group = aktor_main(main_setup(Duration::from_secs(5), async |app| {
            if standard {
                app.start(actor!(AktorKind::StdThread), ()).await
            } else {
                app.start(actor!(AktorKind::TokioThread), ()).await
            }
        }))
        .await
        .er_test()?;

        let report = group.close_now().await.to_string();
        assert!(report.contains("cleanup refused"), "{report}");
        assert!(report.contains("hook drop died"), "{report}");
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
        macro_rules! actor {
            ($kind:expr) => {
                AktorNew {
                    name: "failed operation".into(),
                    kind: $kind(AktorStuck::Kill),
                    start,
                    end,
                }
            };
        }
        let started = aktor_main(main_setup(Duration::from_secs(5), async |app| {
            if standard {
                app.start(actor!(AktorKind::StdThread), ()).await
            } else {
                app.start(actor!(AktorKind::TokioThread), ()).await
            }
        }))
        .await
        .er_test()?;
        let completion = started.wait_until_closed();
        let actor = &started;
        drop(fail_operation(actor).push());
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
        if !report.to_string().contains("secondary cleanup sentinel") {
            missing.push(format!(
                "standard={standard}: missing secondary cleanup panic"
            ));
        }
        let cleaned = Arc::new(AtomicUsize::new(0));
        let count = cleaned.clone();
        let (acquired, opened) = tokio::sync::oneshot::channel();
        macro_rules! rollback {
            ($app:expr, $kind:expr) => {{
                let ready = AktorNew {
                    name: "ready".into(),
                    kind: $kind(AktorStuck::Kill),
                    start: aktor::AktorStart::Ready(async move || acquired.send(()).unwrap()),
                    end: async move |_| {
                        count.fetch_add(1, Ordering::SeqCst);
                        Err(((), format!("{}", FormatPanic(false))))
                    },
                };
                let failed = AktorNew {
                    name: "failed setup".into(),
                    kind: $kind(AktorStuck::Kill),
                    start: aktor::AktorStart::Try(async move || {
                        opened.await.unwrap();
                        Err::<(), _>(((), format!("{}", FormatPanic(false))))
                    }),
                    end: (),
                };

                $app.start(ready, ()).await;
                $app.start(failed, ()).await
            }};
        }
        let attempt = aktor_main(main_setup(Duration::from_secs(5), async |app| {
            if standard {
                rollback!(app, AktorKind::StdThread)
            } else {
                rollback!(app, AktorKind::TokioThread)
            }
        }));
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
        let actor = AktorNew {
            name: "hostile startup".into(),
            kind: AktorKind::TokioThread(AktorStuck::Kill),
            start: aktor::AktorStart::Try(async move || {
                let error = FormatPanic(source);
                error.source();
                Err::<(), _>(((), format!("{error}")))
            }),
            end: (),
        };

        let attempt = aktor_main(main_setup(Duration::from_secs(5), async |app| {
            app.start(actor, ()).await
        }));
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
                    }
                };
            }
            let release_b = Arc::new(Notify::new());
            let closing = release_b.clone();
            let close_signal = AktorNew {
                name: "close signal".into(),
                kind: $kind,
                start: aktor::AktorStart::Ready(async || ()),
                end: move |()| closing.notify_one(),
            };

            let actors = aktor_main(main_setup(Duration::from_secs(5), async |app| -> Boot<_> {
                let first = app.start(actor!("first"), ()).await;
                let later = app.start(actor!("later"), ()).await;
                app.start(close_signal, ()).await;

                Ok((first, later))
            }));
            let actors = actors.await.unwrap();
            let entered_a = Arc::new(Notify::new());
            let entered_b = Arc::new(Notify::new());
            let release_a = Arc::new(Notify::new());
            let first = gated(
                &actors.0,
                entered_a.clone(),
                release_a.clone(),
                "first actor sentinel",
            )
            .push();
            let later = gated(
                &actors.1,
                entered_b.clone(),
                release_b.clone(),
                "later actor sentinel",
            )
            .push();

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
            check!(AktorKind::TokioLocal {
                executor: &executor
            });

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
        .enable_time()
        .build()
        .er_test()?;
    let executor = tokio::task::LocalSet::new();
    runtime.block_on(executor.run_until(async {
        let dropped = Rc::new(Cell::new(0));
        let cleanup = Broken(dropped.clone(), 1, "cleanup capture sentinel");
        let actor = AktorNew {
            name: "closure drops".into(),
            kind: AktorKind::TokioLocal {
                executor: &executor,
            },
            start: AktorStart::Try(async || Err::<(), _>(((), "initialization refused".into()))),
            end: async move |_| {
                std::hint::black_box(&cleanup);
            },
        };

        let attempt = aktor_main(main_setup(std::time::Duration::from_secs(1), async |app| {
            app.start(actor, ()).await
        }));

        let (_, report) = er_assert_err!(attempt.await);
        assert_eq!(dropped.get(), 1);
        assert!(report.contains("initialization refused"), "{report}");
        assert!(report.contains("cleanup capture sentinel"), "{report}");
        ErTest::Ok(())
    }))?;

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
        macro_rules! actor {
            ($name:expr, $kind:expr) => {
                AktorNew {
                    name: $name.into(),
                    kind: $kind,
                    start: AktorStart::Ready(async || ()),
                    end: async |_| {
                        Err::<(), _>((DropPanicError, String::from("original cleanup sentinel")))
                    },
                }
            };
        }

        let app = aktor_main(main_setup(
            Duration::from_secs(1),
            async |app| -> Boot<()> {
                if is_task {
                    let kind = AktorKind::TokioTask {
                        stuck: AktorStuck::Kill,
                        runtime: tokio::runtime::Handle::current(),
                    };
                    app.start(actor!("task", kind), ()).await;
                } else {
                    let kind = AktorKind::TokioThread(AktorStuck::Kill);
                    app.start(actor!("thread", kind), ()).await;
                }

                Ok(())
            },
        ))
        .await
        .er_test()?;
        let report = app.close_now().await;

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
