use super::*;
use er::*;

#[tokio::test]
async fn end_process() -> ErTest {
    let Ok(case) = std::env::var("AKTOR_TEST_CASE") else {
        for (case, code, report_failed) in [
            ("quit", 0, false),
            ("callback panic", 1, false),
            ("awaited crash", 1, true),
            ("app error", 1, true),
        ] {
            let output = support::process::run_process("watchdog::end_process", case);
            let stdout = String::from_utf8_lossy(&output.stdout);
            let stderr = String::from_utf8_lossy(&output.stderr);

            assert_eq!(output.status.code(), Some(code), "{case}: {stderr}");
            assert!(
                stdout.ends_with(&format!("on_close failed: {report_failed}")),
                "{stdout}"
            );
        }

        return Ok(());
    };

    let panics = case == "callback panic";
    let app = aktor_main(AktorMainSetup {
        start: async |app| app.start(support::thread_actor((), 1), ()).await,
        on_failure: Box::new(|(_, report)| eprintln!("{report}")),
        on_close: Box::new(move |closed| {
            print!("on_close failed: {}", closed.is_err());
            if panics {
                panic!("on_close panicked after the clean report");
            }
        }),
        grace: Duration::from_secs(2),
        process: aktor::AktorProcess::Exit,
    })
    .await
    .er_test()?;

    match case.as_str() {
        "quit" | "callback panic" => {
            drop(app.close_now().await);
            panic!("the close wait returned before the process exited");
        }
        "awaited crash" => {
            call(&app, async |_| panic!("actor crashed")).await;
            panic!("the crashed call returned");
        }
        "app error" => {
            let error = std::io::Error::other("disk full");
            drop(app.close_with(Err::<(), _>(error)).await);
            panic!("the close wait returned before the process exited");
        }
        _ => panic!("unknown case: {case}"),
    }
}

struct KillOnDrop(Option<std::process::Child>);
impl Drop for KillOnDrop {
    fn drop(&mut self) {
        if let Some(child) = &mut self.0
            && let Err(error) = child.kill().and_then(|()| child.wait().map(drop))
        {
            eprintln!("a watchdog process stayed: {error}");
        }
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

            let app = aktor::aktor_app(aktor::AktorAppSetup {
                on_failure: Box::new(|(_, report)| eprintln!("{report}")),
                on_close: Box::new(|_| {}),
                grace: Duration::from_secs(2),
                process: aktor::AktorProcess::Exit,
            });
            drop(aktor::aktor_block_on(app.close_now()));
            panic!("the close wait returned before the process exited");
        }

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .er_test()?;

        if mode == "application" {
            return runtime.block_on(async {
                let app = aktor_main(AktorMainSetup {
                    start: async |_| {},
                    on_failure: Box::new(|(_, report)| eprintln!("{report}")),
                    on_close: Box::new(|_| {
                        println!("on_close blocked");
                        std::thread::sleep(Duration::from_secs(60));
                    }),
                    grace: Duration::from_secs(5),
                    process: aktor::AktorProcess::Exit,
                })
                .await
                .er_test()?;

                drop(app.close_now().await);
                panic!("the blocked callback's close wait returned");
            });
        }

        if mode == "stuck start" {
            let started = runtime.block_on(aktor_main(AktorMainSetup {
                start: async |app| {
                    let actor = app.start(support::thread_actor((), 1), ()).await;
                    drop(call(&actor, async |_| panic!("actor crashed")).push());
                    std::thread::sleep(Duration::from_secs(60));
                },
                on_failure: Box::new(|(_, report)| eprintln!("{report}")),
                on_close: Box::new(|closed| println!("{}", closed.unwrap_err().1)),
                grace: Duration::from_secs(2),
                process: aktor::AktorProcess::Exit,
            }));
            panic!("the blocked start came back: {}", started.is_ok());
        }

        #[cfg(target_os = "linux")]
        if mode == "no threads" {
            use rustix::process::{Resource, Rlimit, setrlimit};

            let app = aktor::aktor_app(aktor::AktorAppSetup {
                on_failure: Box::new(|(_, report)| eprintln!("{report}")),
                on_close: Box::new(|closed| println!("{}", closed.unwrap_err().1)),
                grace: Duration::from_secs(2),
                process: aktor::AktorProcess::Exit,
            });
            let none = Some(0);
            setrlimit(
                Resource::Nproc,
                Rlimit {
                    current: none,
                    maximum: none,
                },
            )
            .unwrap();
            drop(aktor::aktor_block_on(app.close_now()));
            panic!("the close wait returned before the process exited");
        }

        if mode == "runtime exit" {
            let (ready, runtime_gone) = std::sync::mpsc::channel();
            let _closing = runtime.block_on(async {
                let started = aktor_main(AktorMainSetup {
                    start: async |app| {
                        app.start(
                            AktorNew {
                                name: "abandoned".into(),
                                kind: AktorKind::TokioThread {
                                    stuck: AktorStuck::Cancel,
                                },
                                start: aktor::AktorStart::Ready(async move || 7_u32),
                                end: (),
                            },
                            (),
                        )
                        .await
                    },
                    on_failure: Box::new(|(_, report)| eprintln!("{report}")),
                    on_close: Box::new(move |closed| {
                        runtime_gone.recv().unwrap();
                        println!("closed fine: {}", closed.is_ok());
                    }),
                    grace: Duration::from_secs(5),
                    process: aktor::AktorProcess::Exit,
                })
                .await
                .er_test()?;
                ErTest::Ok(started.close_now())
            })?;

            drop(runtime);
            ready.send(()).unwrap();
            std::thread::sleep(Duration::from_secs(60));
            panic!("the app stayed alive after the caller's runtime went away");
        }

        if mode == "stderr failure" {
            std::panic::set_hook(Box::new(|_| {}));
            return runtime.block_on(async {
                let started = aktor_main(AktorMainSetup {
                    start: async |app| {
                        app.start(
                            AktorNew {
                                name: "reporting".into(),
                                kind: AktorKind::TokioThread {
                                    stuck: AktorStuck::Cancel,
                                },
                                start: aktor::AktorStart::Ready(async move || 0usize),
                                end: |_| -> () { panic!("report failure") },
                            },
                            (),
                        )
                        .await
                    },
                    on_failure: Box::new(|(_, report)| eprintln!("{report}")),
                    on_close: Box::new(|closed| println!("{}", closed.unwrap_err().1)),
                    grace: Duration::from_secs(5),
                    process: aktor::AktorProcess::Exit,
                })
                .await
                .er_test()?;
                let (ready, acquired) = std::sync::mpsc::channel();

                std::thread::spawn(move || {
                    let stderr = std::io::stderr();
                    let _locked = stderr.lock();

                    ready.send(()).unwrap();
                    std::thread::sleep(Duration::from_secs(60));
                });

                acquired.recv().er_test()?;

                drop(started.close_now().await);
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
                                kind: AktorKind::TokioThread {
                                    stuck: AktorStuck::Cancel,
                                },
                                start: aktor::AktorStart::Ready(async move || {
                                    EXIT.set(Some(exit));
                                }),
                                end: |_| core::future::pending::<()>(),
                            },
                            (),
                        )
                        .await
                    },
                    on_failure: Box::new(|(_, report)| eprintln!("{report}")),
                    on_close: Box::new(move |_| {
                        println!("thread settled: {}", finished.load(Ordering::SeqCst));
                    }),
                    grace: Duration::from_secs(5),
                    process: aktor::AktorProcess::Exit,
                })
                .await
                .er_test()?;

                drop(started.close_now().await);
                panic!("the close wait returned after the thread settled");
            });
        }

        if mode == "zero grace" {
            runtime.block_on(async {
                let started = aktor_main(AktorMainSetup {
                    start: async |app| {
                        app.start(
                            AktorNew {
                                name: "late".into(),
                                kind: AktorKind::TokioThread {
                                    stuck: AktorStuck::Cancel,
                                },
                                start: aktor::AktorStart::Ready(async || ()),
                                end: |_| std::thread::sleep(Duration::from_secs(2)),
                            },
                            (),
                        )
                        .await
                    },
                    on_failure: Box::new(|(_, report)| eprintln!("{report}")),
                    on_close: Box::new(|_| {}),
                    grace: Duration::ZERO,
                    process: aktor::AktorProcess::Exit,
                })
                .await
                .er_test()?;
                assert!(started.close_now().await.is_err());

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
                    std::thread::sleep(Duration::from_secs(60));
                });

                acquired.recv().er_test()?;
            }

            let started = aktor_main(AktorMainSetup {
                start: async |app| {
                    let actor = AktorNew {
                        name: "blocking cleanup".into(),
                        kind: AktorKind::TokioThread {
                            stuck: AktorStuck::Cancel,
                        },
                        start: aktor::AktorStart::Ready(async || ()),
                        end: |_| std::thread::sleep(Duration::from_secs(60)),
                    };
                    app.start(actor, ()).await
                },
                grace: Duration::from_secs(5),
                process: aktor::AktorProcess::Exit,
                on_failure: Box::new(|(_, report)| eprintln!("{report}")),
                on_close: Box::new(|closed| eprintln!("on_close: {}", closed.unwrap_err().1)),
            })
            .await
            .er_test()?;
            started.close_now();
            std::thread::sleep(Duration::from_secs(60));

            ErTest::Ok(())
        })?;

        return Ok(());
    }

    let mut children = Vec::new();
    for (mode, code, report) in [
        ("runtime exit", Some(0), "closed fine: true"),
        ("stuck start", Some(1), "`start` was still running"),
        #[cfg(target_os = "linux")]
        ("no threads", Some(1), "StartWatchdogErr"),
        ("actor", None, ""),
        ("application", Some(1), "on_close blocked"),
        ("settling thread", Some(1), "thread settled: true"),
        ("zero grace", None, ""),
        ("stderr", None, ""),
        ("stderr failure", Some(1), "report failure"),
        ("exit handler", None, ""),
    ] {
        let process = support::process::test_command("watchdog::shutdown")
            .env("AKTOR_GROUP_BLOCKING_PROOF", mode)
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .er_test()?;
        children.push((mode, code, report, KillOnDrop(Some(process))));
    }

    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    for (mode, code, report, mut child) in children {
        let process = child.0.as_mut().unwrap();
        loop {
            if process.try_wait().er_test()?.is_some() {
                break;
            }

            if std::time::Instant::now() >= deadline {
                panic!("shutdown watchdog did not stop blocking {mode}");
            }

            std::thread::sleep(Duration::from_millis(10));
        }

        let output = child.0.take().unwrap().wait_with_output().er_test()?;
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
            if mode == "zero grace" {
                continue;
            }

            #[cfg(unix)]
            {
                use std::os::unix::process::ExitStatusExt;
                assert_eq!(output.status.signal(), Some(9), "{mode}: {stderr}");
            }

            if mode == "actor" {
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
        on_failure: Box::new(|(_, report)| eprintln!("{report}")),
        on_close: Box::new(move |_| {
            entered.send(()).unwrap();
            released.recv().unwrap();
        }),
        grace: Duration::from_millis(200),
        process: aktor::AktorProcess::KeepRunning,
    })
    .await
    .er_test()?;
    let closing = started.close_now();
    inside.await.er_test()?;

    let (cleaned, cleaning) = tokio::sync::oneshot::channel();
    let sibling = aktor_main(AktorMainSetup {
        start: async |app| app.start(support::thread_actor((), 1), ()).await,
        on_failure: Box::new(|(_, report)| eprintln!("{report}")),
        on_close: Box::new(move |_| {
            cleaned.send(()).unwrap();
        }),
        grace: Duration::from_secs(1),
        process: aktor::AktorProcess::KeepRunning,
    })
    .await
    .er_test()?;
    sibling.close_now();
    tokio::time::timeout(Duration::from_secs(2), cleaning)
        .await
        .er_test()?
        .er_test()?;

    tokio::time::timeout(Duration::from_secs(5), closing)
        .await?
        .er_test()?;
    release.send(()).er_test()?;

    Ok(())
}
