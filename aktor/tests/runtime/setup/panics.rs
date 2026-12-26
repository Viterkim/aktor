use super::*;
#[cfg(feature = "local")]
use std::sync::atomic::{AtomicBool, Ordering};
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

            run!(AktorKind::TokioThread {
                stuck: AktorStuck::Cancel
            });
            run!(AktorKind::TokioTask {
                stuck: AktorStuck::Cancel,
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
                kind: AktorKind::TokioLocal {
                    stuck: AktorStuck::Cancel,
                    executor: &local,
                },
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
                kind: AktorKind::TokioLocal {
                    stuck: aktor::AktorStuck::Cancel,
                    executor: &local,
                },
                start: AktorStart::Ready(async || ()),
                end: (),
            };

            let app = aktor_main(main_setup(Duration::from_secs(1), async |app| {
                app.start(actor, ()).await
            }))
            .await
            .er_test()?;
            app.spawn(Broken, AktorAtStop::MustFinish);
            let evidence = app.closed().await.unwrap_err().1;
            assert_eq!(evidence.matches("job poll failed").count(), 1, "{evidence}");
            assert_eq!(evidence.matches("job drop failed").count(), 1, "{evidence}");
            Ok(())
        })
        .await
}

#[tokio::test]
async fn call_and_end_panic() -> ErTest {
    let actor = AktorNew {
        name: "writer".into(),
        kind: AktorKind::TokioThread {
            stuck: AktorStuck::Cancel,
        },
        start: AktorStart::Ready(async || 0_u32),
        end: |_| -> () { panic!("secondary cleanup sentinel") },
    };
    let app = aktor_main(main_setup(Duration::from_secs(5), async |app| {
        app.start(actor, ()).await
    }))
    .await
    .er_test()?;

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

            let actors = aktor_main(main_setup(Duration::from_secs(5), async |app| {
                let first = app.start(actor!("first"), ()).await;
                let later = app.start(actor!("later"), ()).await;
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
            check!(AktorKind::TokioThread {
                stuck: AktorStuck::Cancel
            });
            #[cfg(feature = "local")]
            check!(AktorKind::TokioLocal {
                stuck: aktor::AktorStuck::Cancel,
                executor: &executor
            });

            ErTest::Ok(())
        })
        .await
}

#[cfg(feature = "local")]
#[aktor]
async fn slow_call(_: &mut Arc<AtomicBool>, takes: Duration) {
    tokio::time::sleep(takes).await;
}

#[cfg(feature = "local")]
#[tokio::test]
async fn end_gets_its_own_grace() -> ErTest {
    let grace = Duration::from_millis(200);

    macro_rules! check {
        ($setup:ident($($clock:expr)?), $kind:expr, $takes:expr) => { async {
            let saved = Arc::new(AtomicBool::new(false));
            let state = saved.clone();
            let actor = AktorNew {
                name: "storage".into(),
                kind: $kind,
                start: AktorStart::Ready(async move || state),
                end: async move |saved: Arc<AtomicBool>| {
                    tokio::time::sleep(grace / 2).await;
                    saved.store(true, Ordering::Relaxed);
                },
            };
            let app = aktor_main($setup($($clock,)? grace, async |app| {
                app.start(actor, ()).await
            }))
            .await
            .er_test()?;

            let _call = slow_call(&app, $takes).push();
            let closed = app.close_now().await;
            assert!(saved.load(Ordering::Relaxed), "{closed:?}");

            ErTest::Ok(())
        } };
    }

    let executor = tokio::task::LocalSet::new();
    let hangs = Duration::from_secs(60);
    executor
        .run_until(async {
            for (stuck, takes) in [
                (AktorStuck::Cancel, hangs),
                (AktorStuck::Leave, hangs),
                (AktorStuck::Cancel, grace * 3 / 4),
            ] {
                let runtime = tokio::runtime::Handle::current();
                let executor = &executor;
                tokio::try_join!(
                    check!(main_setup(), AktorKind::TokioThread { stuck }, takes),
                    check!(main_setup(), AktorKind::TokioTask { stuck, runtime }, takes),
                    check!(
                        main_setup(),
                        AktorKind::TokioLocal { stuck, executor },
                        takes
                    ),
                    check!(
                        local_setup(local::clock::Tokio),
                        AktorKind::Local { stuck },
                        takes
                    ),
                )?;
            }

            ErTest::Ok(())
        })
        .await
}

#[cfg(feature = "local")]
#[tokio::test]
async fn end_behind_a_hung_actor() -> ErTest {
    macro_rules! check {
        ($setup:ident($($clock:expr)?), $kind:expr $(, $blocked:expr)?) => { async {
            let grace = Duration::from_millis(100);
            let ended = Arc::new(Mutex::new(Vec::new()));
            let storage = ended.clone();
            let slow = |name| {
                let ended = ended.clone();
                async move |()| {
                    tokio::time::sleep(grace * 2).await;
                    ended.lock().unwrap().push(name);
                }
            };

            macro_rules! actor {
                ($name:literal, $end:expr) => {
                    AktorNew {
                        name: $name.into(),
                        kind: $kind,
                        start: AktorStart::Ready(async || ()),
                        end: $end,
                    }
                };
            }
            let storage = actor!("storage", move |()| storage.lock().unwrap().push("storage"));
            let late = actor!("late", slow("late"));
            let hung = actor!("hung", async |()| core::future::pending::<()>().await);
            let first = actor!("first", slow("first"));

            let app = aktor_main($setup($($clock,)? grace, async |app| {
                app.start(storage, ()).await;
                app.start(late, ()).await;
                app.start(hung, ()).await;
                app.start(first, ()).await;
                $(
                    let blocked = AktorNew {
                        name: "blocked".into(),
                        kind: $blocked,
                        start: AktorStart::Ready(async || ()),
                        end: move |()| std::thread::sleep(grace * 9),
                    };
                    app.start(blocked, ()).await;
                )?
            }))
            .await
            .er_test()?;

            let report = app.close_now().await.unwrap_err().1;
            assert_eq!(*ended.lock().unwrap(), ["first", "storage"], "{report}");
            assert!(
                report.contains("Cleanup was interrupted for hung"),
                "{report}"
            );

            ErTest::Ok(())
        } };
    }

    let executor = tokio::task::LocalSet::new();
    let stuck = AktorStuck::Leave;
    let blocked = || AktorKind::TokioThread {
        stuck: AktorStuck::Cancel,
    };
    executor
        .run_until(async {
            let thread = check!(main_setup(), AktorKind::TokioThread { stuck }, blocked());
            let task = check!(
                main_setup(),
                AktorKind::TokioTask {
                    stuck,
                    runtime: tokio::runtime::Handle::current()
                },
                blocked()
            );
            let local = check!(
                main_setup(),
                AktorKind::TokioLocal {
                    stuck,
                    executor: &executor
                },
                blocked()
            );
            tokio::try_join!(thread, task, local)?;

            tokio::time::pause();
            check!(local_setup(local::clock::Tokio), AktorKind::Local { stuck }).await
        })
        .await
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
                stuck: aktor::AktorStuck::Cancel,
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

    let actor = AktorNew {
        name: "writer".into(),
        kind: AktorKind::TokioThread {
            stuck: AktorStuck::Cancel,
        },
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
