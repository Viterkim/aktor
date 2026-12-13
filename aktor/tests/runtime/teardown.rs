use super::*;
use er::*;
use std::panic::AssertUnwindSafe;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::time::Duration;

struct Broken(Arc<AtomicUsize>);
impl Drop for Broken {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
        panic!("independent destructor");
    }
}

#[test]
fn teardown() -> ErTest {
    let Ok(mode) = std::env::var("AKTOR_TEST_CASE") else {
        for mode in [
            "cross queue",
            "cross hooks",
            "cross cancelled",
            "task queue",
            "task hooks",
            "task before",
            "thread unpolled",
            "task latest before",
            "cross intervals",
            "task intervals",
            "cross setup",
        ] {
            let output = support::run_test("teardown::teardown", mode);

            assert!(
                output.status.success(),
                "{mode}: {}",
                String::from_utf8_lossy(&output.stderr)
            );
        }

        return Ok(());
    };

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .er_test()?;

    runtime.block_on(async {
        let count = Arc::new(AtomicUsize::new(0));
        if mode == "thread unpolled" {
            let (handle, app) = thread_actor((), 1).await;
            let primary = std::panic::catch_unwind(AssertUnwindSafe(|| {
                let _request = task_discard(&handle, Broken(count.clone())).into_future();
                panic!("caller failed");
            }))
            .unwrap_err();

            assert_eq!(primary.downcast_ref::<&str>(), Some(&"caller failed"));
            assert_eq!(count.load(Ordering::SeqCst), 1);
            app.close_now().await;
            return ErTest::Ok(());
        }

        if mode.starts_with("cross") {
            let hooks =
                mode.ends_with("hooks") || mode.ends_with("cancelled") || mode.ends_with("setup");
            let before = hooks.then(|| Broken(count.clone()));
            let after = hooks.then(|| Broken(count.clone()));
            let setup_fails = mode.ends_with("setup");
            let dropped = count.clone();
            let at_end = Arc::new(AtomicUsize::new(0));
            let observed = at_end.clone();
            let mut intervals = Vec::new();
            if mode.ends_with("intervals") {
                for _ in 0..2 {
                    let capture = Broken(count.clone());
                    intervals.push(AktorInterval::new(
                        Duration::from_secs(60),
                        async move |_: &mut ()| {
                            std::hint::black_box(&capture);
                        },
                    ));
                }
            }

            let setup = AktorNew {
                name: "teardown cross core".into(),
                kind: AktorKind::EmbassyCrossCore,
                start: AktorStart::Try(async move || {
                    if setup_fails {
                        Err(((), String::from("primary setup")))
                    } else {
                        Ok(())
                    }
                }),
                end: async move |()| {
                    observed.store(dropped.load(Ordering::SeqCst), Ordering::SeqCst);
                },
            }
            .hooks(AktorHooks {
                before_each: move |_: &mut (), _: AktorOperation| {
                    std::hint::black_box(&before);
                },
                after_each: move |_: &mut (), _: AktorOperation| {
                    std::hint::black_box(&after);
                },
                intervals,
            });

            let executor = tokio::task::LocalSet::new();
            let started = executor
                .run_until(async {
                    aktor_start(AktorSetup {
                        actors: setup,
                        grace: AktorLocalGrace {
                            duration: Duration::from_secs(5),
                            spawn: |future| {
                                tokio::task::spawn_local(future);
                            },
                        },
                        on_close: |_| {},
                    })
                    .await
                })
                .await;
            if setup_fails {
                let (_, report) = er_assert_err!(started);
                assert!(report.contains("primary setup"), "{report}");
                assert_eq!(count.load(Ordering::SeqCst), 2);
                return ErTest::Ok(());
            }

            let (app, _) = started.er_test()?;
            let report = if mode.ends_with("queue") {
                crash(&app).cast().await.er_test()?;
                for _ in 0..2 {
                    task_discard(&app, Broken(count.clone()))
                        .cast()
                        .await
                        .er_test()?;
                }

                let report = executor.run_until(app.wait_until_closed()).await;
                assert_eq!(at_end.load(Ordering::SeqCst), 2);
                assert!(report.to_string().contains("primary operation"), "{report}");
                report
            } else if mode.ends_with("cancelled") {
                drop(executor);
                app.wait_until_closed().await
            } else {
                executor.run_until(app.close_now()).await
            };

            assert!(
                report.to_string().contains("independent destructor"),
                "{report}"
            );
        } else {
            let before = (mode.ends_with("hooks") || mode.ends_with("before"))
                .then(|| Broken(count.clone()));
            let after = mode.ends_with("hooks").then(|| Broken(count.clone()));
            let panic_before = mode.ends_with("before");
            let dropped = count.clone();
            let (observed, at_end) = tokio::sync::oneshot::channel();
            let mut intervals = Vec::new();
            if mode.ends_with("intervals") {
                for _ in 0..2 {
                    let capture = Broken(count.clone());

                    intervals.push(AktorInterval::new(
                        Duration::from_secs(60),
                        move |_: AktorTaskState<()>| {
                            std::hint::black_box(&capture);
                            async {}
                        },
                    ));
                }
            }

            let setup = AktorNew {
                name: "teardown task".into(),
                kind: AktorKind::TokioTask {
                    stuck: AktorStuck::Kill,
                    runtime: tokio::runtime::Handle::current(),
                },
                start: aktor::AktorStart::Ready(async || ()),
                end: move |()| observed.send(dropped.load(Ordering::SeqCst)).unwrap(),
            }
            .hooks(AktorHooks {
                before_each: move |_: &mut (), _: AktorOperation| {
                    std::hint::black_box(&before);
                    if panic_before {
                        panic!("primary hook");
                    }
                },
                after_each: move |_: &mut (), _: AktorOperation| {
                    std::hint::black_box(&after);
                },
                intervals,
            });

            let actors = aktor_start(AktorSetup {
                actors: setup,
                on_close: |_| {},
                grace: aktor::AktorGrace {
                    duration: Duration::from_secs(5),
                    process: aktor::AktorProcess::KeepRunning,
                },
            });
            let (actors, _) = actors.await.unwrap();
            let latest = if mode == "task latest before" {
                Some(task_discard(&actors, Broken(count.clone())).latest())
            } else {
                None
            };

            if mode == "task before" {
                task_discard(&actors, Broken(count.clone())).cast().await;
            } else if mode.ends_with("queue") {
                let (entered, entering) = tokio::sync::oneshot::channel();
                let (release, released) = tokio::sync::oneshot::channel();

                task_crash(&actors, entered, released).cast().await;
                entering.await.unwrap();

                for _ in 0..2 {
                    task_discard(&actors, Broken(count.clone())).cast().await;
                }

                release.send(()).unwrap();
            } else if latest.is_none() {
                actors.close_now();
            }

            let report = actors.wait_until_closed().await;

            if mode.ends_with("queue") {
                assert_eq!(at_end.await?, 2);
            }
            assert!(report.failed(), "{report}");
            assert_eq!(
                report.to_string().matches("independent destructor").count(),
                2,
                "{report}"
            );

            if mode.ends_with("queue") || mode.ends_with("before") {
                assert!(report.to_string().contains(if mode.ends_with("queue") {
                    "primary operation"
                } else {
                    "primary hook"
                }));
            }

            drop(latest);
        }

        assert_eq!(count.load(Ordering::SeqCst), 2);
        ErTest::Ok(())
    })?;

    Ok(())
}

#[aktor]
async fn task_crash(
    _: &mut (),
    entered: tokio::sync::oneshot::Sender<()>,
    release: tokio::sync::oneshot::Receiver<()>,
) {
    entered.send(()).unwrap();
    release.await.unwrap();
    panic!("primary operation");
}
#[aktor(latest)]
async fn task_discard(_: &mut (), _: Broken) {}

#[aktor]
async fn crash(_: &mut ()) {
    panic!("primary operation");
}
