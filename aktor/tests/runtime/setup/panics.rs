use super::*;
use std::time::Duration;

struct BrokenValue;
impl Drop for BrokenValue {
    fn drop(&mut self) {
        panic!("value drop");
    }
}

#[aktor]
async fn echo_value(_: &mut (), value: BrokenValue) -> BrokenValue {
    value
}

#[tokio::test]
async fn hook_and_value_panic() -> ErTest {
    if std::env::var_os("AKTOR_TEST_CASE").is_none() {
        support::run_test("setup::panics::hook_and_value_panic", "hooks");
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
                        before_each: Some(Box::new(move |_: &mut (), _| {
                            if before {
                                panic!("hook failed");
                            }
                        })),
                        after_each: Some(Box::new(move |_: &mut (), _| {
                            if !before {
                                panic!("hook failed");
                            }
                        })),
                        ..AktorHooks::NONE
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

                    let report = app.closed().await.unwrap_err().1;
                    assert!(
                        report.contains("hook failed") && report.contains("value drop"),
                        "{report}"
                    );
                }};
            }

            run!(AktorKind::TokioThread);
            run!(AktorKind::TokioTask {
                runtime: tokio::runtime::Handle::current(),
            });
        }
    }

    Ok(())
}

#[aktor]
async fn fail_operation(_: &u32) {
    panic!("primary operation sentinel");
}

#[cfg(feature = "local")]
#[tokio::test]
async fn local_late_cleanup() -> ErTest {
    let local = tokio::task::LocalSet::new();
    local
        .run_until(async {
            let actor = AktorNew {
                name: "writer".into(),
                kind: AktorKind::TokioLocal { executor: &local },
                start: AktorStart::Ready(async || 0_u32),
                end: async |_| Err::<(), _>(((), String::from("late flush"))),
            };

            let app = aktor_main(main_setup(Duration::from_secs(1), async |app| {
                app.start(actor, ()).await
            }))
            .await
            .er_test()?;
            drop(fail_operation(&app).push());

            let report = app.closed().await.unwrap_err().1;
            assert!(
                report.contains("primary operation sentinel") && report.contains("late flush"),
                "{report}"
            );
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

            let (tell, mut heard) = tokio::sync::mpsc::unbounded_channel();
            let setup = main_setup(Duration::from_secs(1), async |app| {
                app.start(actor, ()).await
            });
            let app = aktor_main(AktorMainSetup {
                on_failure: Box::new(move |(_, report)| tell.send(report).unwrap()),
                ..setup
            })
            .await
            .er_test()?;

            drop(app.spawn(Broken, AktorAtStop::MustFinish));
            for text in ["job poll failed", "job drop failed"] {
                let report = heard.recv().await.er_test()?;
                assert_eq!(report.matches(text).count(), 1, "{report}");
            }
            app.close_now().await.er_test()?;
            Ok(())
        })
        .await
}

#[tokio::test]
async fn call_and_end_panic() -> ErTest {
    let actor = AktorNew {
        name: "writer".into(),
        kind: AktorKind::TokioThread,
        start: AktorStart::Ready(async || 0_u32),
        end: |_| -> () { panic!("secondary cleanup sentinel") },
    };
    let app = support::start(actor).await.er_test()?;

    drop(fail_operation(&app).push());
    let report = app.closed().await.unwrap_err().1;
    assert!(
        report.contains("primary operation sentinel")
            && report.contains("secondary cleanup sentinel"),
        "{report}"
    );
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
    macro_rules! check {
        ($kind:expr) => {{
            let actor = |name: &str| AktorNew {
                name: name.into(),
                kind: $kind,
                start: AktorStart::Ready(async || 0u32),
                end: (),
            };
            let release_b = Arc::new(Notify::new());
            let closing = release_b.clone();
            let close_signal = AktorNew {
                name: "close signal".into(),
                kind: $kind,
                start: aktor::AktorStart::Ready(async || ()),
                end: move |()| closing.notify_one(),
            };

            let actors = aktor_main(main_setup(Duration::from_secs(5), async |app| {
                let first = app.start(actor("first"), ()).await;
                let later = app.start(actor("later"), ()).await;
                app.start(close_signal, ()).await;

                (first, later)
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
            let report = tokio::time::timeout(Duration::from_secs(3), actors.closed())
                .await
                .unwrap()
                .unwrap_err()
                .1;

            assert!(
                report.contains("first actor sentinel") && report.contains("later actor sentinel"),
                "{report}"
            );
            drop((first, later));
        }};
    }

    let executor = tokio::task::LocalSet::new();
    executor
        .run_until(async {
            check!(AktorKind::TokioThread);
            #[cfg(feature = "local")]
            check!(AktorKind::TokioLocal {
                executor: &executor
            });

            ErTest::Ok(())
        })
        .await
}

#[cfg(feature = "local")]
#[test]
fn closures() -> ErTest {
    if std::env::var("AKTOR_TEST_CASE").as_deref() != Ok("closure drops") {
        support::run_test("setup::panics::closures", "closure drops");
        return Ok(());
    }

    struct Broken;
    impl Drop for Broken {
        fn drop(&mut self) {
            panic!("cleanup capture sentinel");
        }
    }

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .er_test()?;
    let executor = tokio::task::LocalSet::new();
    runtime.block_on(executor.run_until(async {
        let cleanup = Broken;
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
        assert!(report.contains("cleanup capture sentinel"), "{report}");
        ErTest::Ok(())
    }))
}

#[tokio::test]
async fn cleanup_error_drop_panic_keeps_report() -> ErTest {
    struct DropPanicError;
    impl Drop for DropPanicError {
        fn drop(&mut self) {
            panic!("cleanup error drop sentinel");
        }
    }

    let actor = AktorNew {
        name: "writer".into(),
        kind: AktorKind::TokioThread,
        start: AktorStart::Ready(async || ()),
        end: async |_| Err::<(), _>((DropPanicError, String::from("original cleanup sentinel"))),
    };
    let app = aktor_main(main_setup(Duration::from_secs(1), async |app| {
        app.start(actor, ()).await
    }))
    .await
    .er_test()?;

    let report = app.close_now().await.unwrap_err().1;
    assert!(
        report.contains("original cleanup sentinel")
            && report.contains("cleanup error drop sentinel"),
        "{report}"
    );
    Ok(())
}
