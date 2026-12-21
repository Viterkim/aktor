use super::*;
use er::*;

#[tokio::test]
async fn end_process() -> ErTest {
    let Ok(case) = std::env::var("AKTOR_TEST_CASE") else {
        for (case, code, report_failed) in [
            ("quit", 0, false),
            ("slow callback", 0, false),
            ("callback panic", 1, false),
            ("crash", 1, true),
            ("awaited crash", 1, true),
        ] {
            let output = support::process::run_process("watchdog::end_process", case);
            let stdout = String::from_utf8_lossy(&output.stdout);
            let stderr = String::from_utf8_lossy(&output.stderr);

            assert_eq!(output.status.code(), Some(code), "{case}: {stderr}");
            assert!(
                stdout.ends_with(&format!("on_close failed: {report_failed}")),
                "{stdout}"
            );
            assert!(
                !stderr.contains("ShutdownDeadlineReached"),
                "{case}: {stderr}"
            );
        }

        return Ok(());
    };

    let delay = if case == "slow callback" { 350 } else { 20 };
    let panics = case == "callback panic";
    let app = aktor_main(AktorMainSetup {
        start: async |app| app.start(support::thread_actor((), 1), ()).await,
        on_close: async move |report| {
            tokio::time::sleep(Duration::from_millis(delay)).await;
            print!("on_close failed: {}", report.failed());
            if panics {
                panic!("on_close panicked after the clean report");
            }
        },
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(2),
            process: aktor::AktorProcess::End,
        },
    })
    .await
    .er_test()?;

    match case.as_str() {
        "quit" | "slow callback" | "callback panic" => {
            app.close_now().await;
            panic!("the close wait returned before the process exited");
        }
        "crash" => drop(call(&app, async |_| panic!("actor crashed")).push()),
        "awaited crash" => {
            call(&app, async |_| panic!("actor crashed")).await;
            panic!("the crashed call returned");
        }
        _ => panic!("unknown case: {case}"),
    }

    core::future::pending().await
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
            return runtime.block_on(async {
                let app = aktor_main(AktorMainSetup {
                    start: async |_| {},
                    on_close: |_| {
                        println!("on_close blocked");
                        std::thread::sleep(Duration::from_secs(10));
                    },
                    grace: aktor::AktorGrace {
                        duration: Duration::from_millis(300),
                        process: aktor::AktorProcess::End,
                    },
                })
                .await
                .er_test()?;

                app.close_now().await;
                panic!("the blocked callback's close wait returned");
            });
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

            return runtime.block_on(async {
                let group = aktor_main(AktorMainSetup {
                    start: async |app| {
                        app.start(
                            AktorNew {
                                name: "broken formatter".into(),
                                kind: AktorKind::TokioThread(AktorStuck::Kill),
                                start: aktor::AktorStart::Ready(async || ()),
                                end: |_| Err::<(), _>(((), format!("{broken}", broken = Broken))),
                            },
                            (),
                        )
                        .await
                    },
                    on_close: |report| println!("{report}"),
                    grace: aktor::AktorGrace {
                        duration: Duration::from_millis(200),
                        process: aktor::AktorProcess::End,
                    },
                })
                .await
                .er_test()?;
                group.close_now().await;
                panic!("the failed close wait returned");
            });
        }

        if mode == "runtime exit" || mode == "runtime exit actor" {
            let ready = Arc::new(Notify::new());
            let runtime_gone = ready.clone();
            let completed = runtime.block_on(async {
                let started = aktor_main(AktorMainSetup {
                    start: async |app| {
                        app.start(
                            AktorNew {
                                name: "abandoned".into(),
                                kind: AktorKind::TokioThread(AktorStuck::Kill),
                                start: aktor::AktorStart::Ready(async move || 7_u32),
                                end: (),
                            },
                            (),
                        )
                        .await
                    },
                    on_close: async move |report| {
                        runtime_gone.notified().await;
                        println!("{report}");
                    },
                    grace: aktor::AktorGrace {
                        duration: Duration::from_millis(200),
                        process: aktor::AktorProcess::End,
                    },
                })
                .await
                .er_test()?;
                ErTest::Ok(started.close_now())
            })?;

            if mode == "runtime exit" {
                ready.notify_one();
                runtime.block_on(completed);
                panic!("the close wait returned on the caller's runtime");
            }
            drop(runtime);
            ready.notify_one();
            std::thread::sleep(Duration::from_secs(10));
            panic!("the app stayed alive after the caller's runtime went away");
        }

        if mode == "stderr failure" || mode == "stderr callback" {
            std::panic::set_hook(Box::new(|_| {}));
            return runtime.block_on(async {
                let started = aktor_main(AktorMainSetup {
                    start: async |app| {
                        app.start(
                            AktorNew {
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
                            },
                            (),
                        )
                        .await
                    },
                    on_close: {
                        let overrun = mode == "stderr callback";
                        async move |report| {
                            println!("{report}");
                            if overrun {
                                core::future::pending::<()>().await;
                            }
                        }
                    },
                    grace: aktor::AktorGrace {
                        duration: Duration::from_millis(200),
                        process: aktor::AktorProcess::End,
                    },
                })
                .await
                .er_test()?;
                let (ready, acquired) = std::sync::mpsc::channel();

                let fill_pipe = mode == "stderr callback";
                std::thread::spawn(move || {
                    use std::io::Write;

                    let stderr = std::io::stderr();
                    let mut locked = stderr.lock();
                    ready.send(()).unwrap();

                    if fill_pipe {
                        locked.write_all(&vec![b' '; 1024 * 1024]).unwrap();
                    } else {
                        std::thread::sleep(Duration::from_secs(10));
                    }
                });

                acquired.recv().er_test()?;

                started.close_now().await;
                panic!("the close wait returned with stderr locked");
            });
        }

        if mode == "settling thread" {
            return runtime.block_on(async {
                struct ThreadExit(Arc<AtomicBool>);
                impl Drop for ThreadExit {
                    fn drop(&mut self) {
                        std::thread::sleep(Duration::from_millis(5));
                        self.0.store(true, Ordering::SeqCst);
                    }
                }
                thread_local! {
                    static EXIT: std::cell::RefCell<Option<ThreadExit>> =
                        const { std::cell::RefCell::new(None) };
                }

                let finished = Arc::new(AtomicBool::new(false));
                let exit = ThreadExit(finished.clone());
                let started = aktor_main(AktorMainSetup {
                    start: async |app| {
                        app.start(
                            AktorNew {
                                name: "settling".into(),
                                kind: AktorKind::TokioThread(AktorStuck::Kill),
                                start: aktor::AktorStart::Ready(async move || {
                                    EXIT.set(Some(exit));
                                }),
                                end: |_| core::future::pending::<()>(),
                            },
                            (),
                        )
                        .await
                    },
                    on_close: move |_| {
                        println!("thread settled: {}", finished.load(Ordering::SeqCst));
                    },
                    grace: aktor::AktorGrace {
                        duration: Duration::from_millis(200),
                        process: aktor::AktorProcess::End,
                    },
                })
                .await
                .er_test()?;

                started.close_now().await;
                panic!("the close wait returned after the thread settled");
            });
        }

        if matches!(&*mode, "zero grace" | "tiny grace") {
            runtime.block_on(async {
                let grace = if mode == "zero grace" {
                    Duration::ZERO
                } else {
                    Duration::from_millis(1)
                };

                let started = aktor_main(AktorMainSetup {
                    start: async |app| {
                        app.start(
                            AktorNew {
                                name: "late".into(),
                                kind: AktorKind::TokioThread(AktorStuck::Kill),
                                start: aktor::AktorStart::Ready(async || ()),
                                end: |_| std::thread::sleep(Duration::from_secs(2)),
                            },
                            (),
                        )
                        .await
                    },
                    on_close: |_| {},
                    grace: aktor::AktorGrace {
                        duration: grace,
                        process: aktor::AktorProcess::End,
                    },
                })
                .await
                .er_test()?;
                assert!(started.close_now().await.failed());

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
            let (told, closed) = tokio::sync::oneshot::channel();
            let mut started = Box::pin(aktor_main(AktorMainSetup {
                start: async |app| {
                    app.start(
                        AktorNew {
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
                        },
                        (),
                    )
                    .await
                },
                grace: aktor::AktorGrace {
                    duration: Duration::from_millis(200),
                    process: aktor::AktorProcess::End,
                },
                on_close: move |report| {
                    if setup_blocks {
                        told.send(report).unwrap();
                    } else {
                        eprintln!("on_close: {report}");
                    }
                },
            }));

            if setup_blocks {
                tokio::select! {
                    _ = &mut started => panic!("the blocked start finished"),
                    entered = entering => entered.er_test()?,
                }
                drop(started);
                println!("after cancellation: {}", closed.await.er_test()?);
            } else {
                let app = started.await.er_test()?;
                app.close_now();
                std::thread::sleep(Duration::from_secs(10));
            }

            ErTest::Ok(())
        })?;

        return Ok(());
    }

    for (mode, code, report) in [
        ("runtime exit", Some(0), "Shutdown complete"),
        ("runtime exit actor", Some(0), "Shutdown complete"),
        ("formatter panic", Some(1), "error display broke"),
        ("actor", None, ""),
        ("leave", None, ""),
        ("application", Some(1), "on_close blocked"),
        (
            "setup",
            Some(0),
            "left running at shutdown for blocking cleanup",
        ),
        ("settling thread", Some(1), "thread settled: true"),
        ("zero grace", None, ""),
        ("tiny grace", None, ""),
        ("stderr", None, ""),
        ("stderr failure", Some(1), "report failure"),
        ("stderr callback", Some(1), "Shutdown complete"),
        ("exit handler", None, ""),
        #[cfg(unix)]
        ("abort handler", None, ""),
    ] {
        let mut process = support::process::test_command("watchdog::shutdown")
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
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);

        assert!(
            stderr
                .lines()
                .any(|line| line == format!("watchdog case: {mode}")),
            "watchdog process did not enter {mode}"
        );

        if let Some(code) = code {
            assert_eq!(output.status.code(), Some(code), "{mode}: {stderr}");
            assert!(stdout.contains(report), "{mode}: {stdout}");
            assert!(!stderr.contains("ShutdownDeadlineReached"), "{mode}");
        } else {
            assert!(!output.status.success());
            // With next to no grace the app can exit with 1 before the kill.
            if matches!(mode, "zero grace" | "tiny grace") {
                continue;
            }

            #[cfg(unix)]
            {
                use std::os::unix::process::ExitStatusExt;
                assert_eq!(output.status.signal(), Some(9), "{mode}: {stderr}");
            }

            if mode != "stderr" {
                assert!(
                    stderr.contains("on_close:") && stderr.contains("blocking cleanup"),
                    "{mode}: {stderr}"
                );
            }
        }
    }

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
    let started = aktor_main(AktorMainSetup {
        start: async |app| app.start(support::thread_actor((), 1), ()).await,
        on_close: async move |_| {
            entered.send(()).unwrap();
            released.recv().unwrap();
        },
        grace: aktor::AktorGrace {
            duration: Duration::from_millis(200),
            process: aktor::AktorProcess::KeepRunning,
        },
    })
    .await
    .er_test()?;
    let closing = started.close_now();
    inside.await.er_test()?;

    let (cleaned, cleaning) = tokio::sync::oneshot::channel();
    let sibling = aktor_main(AktorMainSetup {
        start: async |app| app.start(support::thread_actor((), 1), ()).await,
        on_close: move |_| {
            cleaned.send(()).unwrap();
        },
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(1),
            process: aktor::AktorProcess::KeepRunning,
        },
    })
    .await
    .er_test()?;
    sibling.close_now();
    tokio::time::timeout(Duration::from_secs(2), cleaning)
        .await
        .er_test()?
        .er_test()?;

    let report = tokio::time::timeout(Duration::from_secs(1), closing).await?;
    report.into_result().er_test()?;
    release.send(()).er_test()?;

    Ok(())
}
