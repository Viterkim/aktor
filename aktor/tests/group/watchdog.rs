use super::*;
use er::*;

struct StartupDrop(Arc<AtomicBool>);

impl Drop for StartupDrop {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

#[test]
fn shutdown() -> ErTest {
    if let Ok(mode) = std::env::var("AKTOR_GROUP_BLOCKING_PROOF") {
        eprintln!("watchdog case: {mode}");
        if mode == "exit handler" {
            unsafe extern "C" {
                fn atexit(callback: extern "C" fn()) -> core::ffi::c_int;
            }
            extern "C" fn wait_forever() {
                loop {
                    std::thread::sleep(Duration::from_secs(10));
                }
            }

            // The callback has static lifetime and the C calling convention.
            assert_eq!(unsafe { atexit(wait_forever) }, 0);
        }

        #[cfg(unix)]
        if mode == "abort handler" {
            unsafe extern "C" {
                fn signal(
                    number: core::ffi::c_int,
                    handler: extern "C" fn(core::ffi::c_int),
                ) -> usize;
            }
            extern "C" fn wait_forever(_: core::ffi::c_int) {
                loop {
                    std::hint::spin_loop();
                }
            }

            // The handler only spins, without calling anything unsafe in a signal.
            assert_ne!(unsafe { signal(6, wait_forever) }, usize::MAX);
        }

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .er_test()?;

        if mode == "application" {
            runtime.block_on(async {
                let grace = Duration::from_millis(100);
                let (entered, notified) = tokio::sync::oneshot::channel();
                let (release, held) = std::sync::mpsc::channel();
                let (app, _) = aktor_start(AktorSetup {
                    actors: (),
                    on_close: move |_| {
                        entered.send(()).unwrap();
                        held.recv().unwrap();
                    },
                    grace: aktor::AktorGrace {
                        duration: grace,
                        stuck: aktor::AktorGroupStuck::AbortProcess,
                    },
                })
                .await
                .er_test()?;

                app.close_now();
                let stop = app.wait_until_closed();
                tokio::time::timeout(Duration::from_secs(1), notified)
                    .await?
                    .er_test()?;
                tokio::time::sleep(grace * 2).await;
                assert!(!stop.await.failed());
                release.send(()).er_test()?;
                ErTest::Ok(())
            })?;
            return Ok(());
        }

        if mode == "formatter panic" {
            struct Broken;
            impl std::fmt::Display for Broken {
                fn fmt(&self, _: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                    panic!("error display broke");
                }
            }
            impl std::fmt::Debug for Broken {
                fn fmt(&self, _: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                    panic!("error debug broke");
                }
            }
            impl std::error::Error for Broken {}

            runtime.block_on(async {
                let group = aktor_start(AktorSetup {
                    actors: AktorNew {
                        name: "broken formatter".into(),
                        kind: AktorKind::TokioThread(AktorStuck::Kill),
                        start: aktor::AktorStart::Ready(async || ()),
                        end: |_| Err::<(), _>(((), format!("{broken}", broken = Broken))),
                        hooks: AktorHooks::NONE,
                        capacity: 32,
                    },
                    on_close: |_| {},
                    grace: aktor::AktorGrace {
                        duration: Duration::from_millis(200),
                        stuck: aktor::AktorGroupStuck::AbortProcess,
                    },
                });
                let (group, _) = group.await.er_test()?;
                group.close_now();
                let report = group.wait_until_closed().await;

                assert!(report.to_string().contains("error display broke"));

                ErTest::Ok(())
            })?;

            return Ok(());
        }

        if mode == "runtime exit" || mode == "runtime exit actor" {
            let cleaned = Arc::new(AtomicBool::new(false));
            let cleanup = cleaned.clone();
            let completed = runtime.block_on(async {
                let started = aktor_start(AktorSetup {
                    actors: AktorNew {
                        name: "abandoned".into(),
                        kind: AktorKind::TokioThread(AktorStuck::Kill),
                        start: aktor::AktorStart::Ready(async move || 7_u32),
                        end: (),
                        hooks: AktorHooks::NONE,
                        capacity: 32,
                    },
                    on_close: move |_| {
                        cleanup.store(true, Ordering::SeqCst);
                    },
                    grace: aktor::AktorGrace {
                        duration: Duration::from_millis(200),
                        stuck: aktor::AktorGroupStuck::AbortProcess,
                    },
                });
                let (started, _) = started.await.er_test()?;
                if mode == "runtime exit" {
                    started.close_now();
                    started.wait_until_closed().await.into_result().er_test()?;
                }
                started.close_now();
                ErTest::Ok(started.wait_until_closed())
            })?;

            drop(runtime);
            std::thread::sleep(Duration::from_millis(300));

            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .er_test()?;
            let report = runtime.block_on(completed);

            assert!(cleaned.load(Ordering::SeqCst));
            assert!(!report.failed());

            return Ok(());
        }

        if mode == "stderr failure" || mode == "stderr callback" {
            std::panic::set_hook(Box::new(|_| {}));
            runtime.block_on(async {
                let started = aktor_start(AktorSetup {
                    actors: AktorNew {
                        name: "reporting".into(),
                        kind: AktorKind::TokioThread(AktorStuck::Kill),
                        start: aktor::AktorStart::Ready(async move || 0usize),
                        end: {
                            let panic = mode == "stderr failure";
                            move |_| {
                                if panic {
                                    panic!("report failure");
                                }
                            }
                        },
                        hooks: AktorHooks::NONE,
                        capacity: 32,
                    },
                    on_close: {
                        let overrun = mode == "stderr callback";
                        async move |_| {
                            if overrun {
                                core::future::pending::<()>().await;
                            }
                        }
                    },
                    grace: aktor::AktorGrace {
                        duration: Duration::from_millis(200),
                        stuck: aktor::AktorGroupStuck::AbortProcess,
                    },
                });
                let (started, _) = started.await.er_test()?;
                let (ready, acquired) = std::sync::mpsc::channel();

                let fill_pipe = mode == "stderr callback";
                std::thread::spawn(move || {
                    use std::io::Write;

                    let stderr = std::io::stderr();
                    let mut locked = stderr.lock();
                    ready.send(()).unwrap();

                    if fill_pipe {
                        // The parent reads the pipe after this process exits.
                        locked.write_all(&vec![b' '; 1024 * 1024]).unwrap();
                    } else {
                        std::thread::sleep(Duration::from_secs(10));
                    }
                });

                acquired.recv().er_test()?;

                started.close_now();
                let report = started.wait_until_closed().await;

                if mode == "stderr failure" {
                    assert!(report.to_string().contains("report failure"));
                } else {
                    report.into_result().er_test()?;
                }

                ErTest::Ok(())
            })?;

            return Ok(());
        }

        if mode == "pending setup" {
            runtime.block_on(async {
                let entered = Arc::new(Notify::new());
                let inside = entered.clone();
                let dropped = Arc::new(AtomicBool::new(false));
                let cleanup = dropped.clone();
                let (closed, report) = tokio::sync::oneshot::channel();
                let parent = crate::support::runner_app().await;
                let starting = aktor::aktor_run(
                    &parent,
                    aktor::AktorRunnerSetup {
                        actors: aktor::AktorNew {
                            name: "pending setup".into(),
                            kind: AktorKind::TokioThread(aktor::AktorStuck::Leave),
                            start: aktor::AktorStart::Ready(async move || {
                                let _drop = StartupDrop(cleanup);

                                inside.notify_one();
                                core::future::pending::<()>().await;
                            }),
                            end: async |_| (),
                            hooks: AktorHooks::NONE,
                            capacity: 32,
                        },
                        on_close: move |report| closed.send(report).unwrap(),
                        grace: Duration::from_secs(1),
                    },
                );
                entered.notified().await;
                drop(starting);
                report.await.er_test()?.into_result().er_test()?;
                assert!(dropped.load(Ordering::SeqCst));
                tokio::time::sleep(Duration::from_millis(250)).await;

                ErTest::Ok(())
            })?;

            return Ok(());
        }

        if mode == "settling thread" {
            runtime.block_on(async {
                struct ThreadExit(Arc<AtomicBool>);
                impl Drop for ThreadExit {
                    fn drop(&mut self) {
                        std::thread::sleep(Duration::from_millis(5));
                        self.0.store(true, Ordering::SeqCst);
                    }
                }
                thread_local! {
                    static EXIT: std::cell::RefCell<Option<ThreadExit>> = const { std::cell::RefCell::new(None) };
                }

                let finished = Arc::new(AtomicBool::new(false));
                let exit = ThreadExit(finished.clone());
                let started = aktor_start(AktorSetup {
                    actors: AktorNew {
                        name: "settling".into(), kind: AktorKind::TokioThread(AktorStuck::Kill),
                        start: aktor::AktorStart::Ready(async move || {
                            EXIT.set(Some(exit));

                        }),
                        end: |_| core::future::pending::<()>(),
                        hooks: AktorHooks::NONE, capacity: 1,
                    },
                    on_close: |_| {}, grace: aktor::AktorGrace { duration: Duration::from_millis(200), stuck: aktor::AktorGroupStuck::AbortProcess },
                });
                let (started, _) = started.await.er_test()?;

                started.close_now();
                assert!(started.wait_until_closed().await.failed());
                assert!(finished.load(Ordering::SeqCst), "thread was still settling");
                tokio::time::sleep(Duration::from_millis(150)).await;

                ErTest::Ok(())
            })?;

            return Ok(());
        }

        if matches!(&*mode, "late completion" | "zero grace" | "tiny grace") {
            runtime.block_on(async {
                let grace = match &*mode {
                    "zero grace" => Duration::ZERO,
                    "tiny grace" => Duration::from_millis(1),
                    _ => Duration::from_millis(300),
                };

                let started = aktor_start(AktorSetup {
                    actors: AktorNew {
                        name: "late".into(),
                        kind: AktorKind::TokioThread(AktorStuck::Kill),
                        start: aktor::AktorStart::Ready(async || ()),
                        end: |_| std::thread::sleep(Duration::from_secs(2)),
                        hooks: AktorHooks::NONE,
                        capacity: 1,
                    },
                    on_close: |_| {},
                    grace: aktor::AktorGrace {
                        duration: grace,
                        stuck: aktor::AktorGroupStuck::AbortProcess,
                    },
                });
                let (started, _) = started.await.er_test()?;
                started.close_now();
                assert!(started.wait_until_closed().await.failed());

                core::future::pending::<()>().await;

                ErTest::Ok(())
            })?;

            return Ok(());
        }

        runtime.block_on(async {
            if mode == "stderr" {
                let (ready, acquired) = std::sync::mpsc::channel();

                std::thread::spawn(move || {
                    let stderr = std::io::stderr();
                    let _locked = stderr.lock();

                    ready.send(()).unwrap();
                    std::thread::sleep(Duration::from_secs(10));
                });

                acquired.recv().er_test()?;
            }

            let actor_blocks = matches!(
                &*mode,
                "actor" | "leave" | "stderr" | "exit handler" | "abort handler"
            );
            let setup_blocks = mode == "setup";

            let (entered, entering) = tokio::sync::oneshot::channel();
            let started = aktor_start(aktor::AktorSetup {
                actors: AktorNew {
                    name: "blocking cleanup".into(),
                    kind: AktorKind::TokioThread(if mode == "leave" {
                        AktorStuck::Leave
                    } else {
                        AktorStuck::Kill
                    }),
                    start: aktor::AktorStart::Ready(async move || {
                        if setup_blocks {
                            entered.send(()).unwrap();
                            loop {
                                std::thread::sleep(Duration::from_secs(10));
                            }
                        }
                    }),
                    end: move |_| {
                        if actor_blocks {
                            loop {
                                std::thread::sleep(Duration::from_secs(10));
                            }
                        }
                    },
                    hooks: AktorHooks::NONE,
                    capacity: 1,
                },
                grace: aktor::AktorGrace {
                    duration: Duration::from_millis(200),
                    stuck: aktor::AktorGroupStuck::AbortProcess,
                },
                on_close: |_| {},
            });

            if setup_blocks {
                entering.await.er_test()?;
                drop(started);
            } else {
                let (app, _) = started.await.er_test()?;
                app.close_now();
            }

            // An uninterruptible actor must still cause exit if the report was ignored.
            std::thread::sleep(Duration::from_secs(10));

            ErTest::Ok(())
        })?;

        return Ok(());
    }

    let mut saw_deadline = false;
    for mode in [
        "runtime exit",
        "runtime exit actor",
        "formatter panic",
        "actor",
        "leave",
        "application",
        "setup",
        "pending setup",
        "settling thread",
        "late completion",
        "zero grace",
        "tiny grace",
        "stderr",
        "stderr failure",
        "stderr callback",
        "exit handler",
        #[cfg(unix)]
        "abort handler",
    ] {
        let mut process = support::test_command("watchdog::shutdown")
            .env("AKTOR_GROUP_BLOCKING_PROOF", mode)
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .er_test()?;

        let deadline = std::time::Instant::now() + Duration::from_secs(3);

        loop {
            if process.try_wait().er_test()?.is_some() {
                break;
            }

            if std::time::Instant::now() >= deadline {
                process.kill().er_test()?;
                process.wait().er_test()?;
                panic!("shutdown watchdog did not stop blocking {mode}");
            }

            std::thread::sleep(Duration::from_millis(10));
        }

        let output = process.wait_with_output().er_test()?;
        let forced_exit = !matches!(
            mode,
            "runtime exit"
                | "runtime exit actor"
                | "application"
                | "formatter panic"
                | "pending setup"
                | "settling thread"
                | "stderr failure"
                | "stderr callback"
        );

        assert!(
            String::from_utf8_lossy(&output.stderr)
                .lines()
                .any(|line| line == format!("watchdog case: {mode}")),
            "watchdog process did not enter {mode}"
        );

        if forced_exit {
            assert!(!output.status.success());
            #[cfg(unix)]
            {
                use std::os::unix::process::ExitStatusExt;
                assert_eq!(
                    output.status.signal(),
                    Some(9),
                    "{mode}: {}",
                    String::from_utf8_lossy(&output.stderr)
                );
            }
        } else {
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
        }

        let printed_deadline =
            String::from_utf8_lossy(&output.stderr).contains("ShutdownDeadlineReached");
        if forced_exit {
            saw_deadline |= printed_deadline;
        } else {
            assert!(!printed_deadline, "{mode}");
        }
    }

    assert!(saw_deadline, "no forced exit printed its deadline report");
    Ok(())
}

#[tokio::test]
async fn default_callback() -> ErTest {
    if std::env::var_os("AKTOR_TEST_CASE").is_none() {
        let output = support::run_test("watchdog::default_callback", "blocked callback");

        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );

        return Ok(());
    }

    let (entered, inside) = tokio::sync::oneshot::channel();
    let (release, released) = std::sync::mpsc::channel();
    let started = aktor_start(AktorSetup {
        actors: support::thread_actor((), 1),
        on_close: async move |_| {
            entered.send(()).unwrap();
            released.recv().unwrap();
        },
        grace: aktor::AktorGrace {
            duration: Duration::from_millis(200),
            stuck: aktor::AktorGroupStuck::KeepRunning,
        },
    });
    let (started, _) = started.await.er_test()?;
    let closing = started.wait_until_closed();
    started.close_now();
    inside.await.er_test()?;

    let (cleaned, cleaning) = tokio::sync::oneshot::channel();
    let sibling = aktor_start(AktorSetup {
        actors: support::thread_actor((), 1),
        on_close: move |_| {
            cleaned.send(()).unwrap();
        },
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(1),
            stuck: aktor::AktorGroupStuck::KeepRunning,
        },
    });
    let (sibling, _) = sibling.await.er_test()?;
    sibling.close_now();
    tokio::time::timeout(Duration::from_secs(2), cleaning)
        .await
        .er_test()?
        .er_test()?;

    let report = tokio::time::timeout(Duration::from_secs(1), closing).await?;
    assert!(!report.failed());
    release.send(()).er_test()?;

    Ok(())
}
