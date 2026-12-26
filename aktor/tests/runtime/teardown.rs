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
            "task hooks",
            "thread unpolled",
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
                let _request = discard(&handle, Broken(count.clone())).into_future();
                panic!("caller failed");
            }))
            .unwrap_err();

            assert_eq!(primary.downcast_ref::<&str>(), Some(&"caller failed"));
            app.close_now().await.er_test()?;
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
                kind: AktorKind::EmbassyCrossCore {
                    stuck: aktor::AktorStuck::Cancel,
                },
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
                before_each: Some(Box::new(move |_: &mut (), _: AktorOperation| {
                    std::hint::black_box(&before);
                })),
                after_each: Some(Box::new(move |_: &mut (), _: AktorOperation| {
                    std::hint::black_box(&after);
                })),
                intervals,
                ..AktorHooks::NONE
            });

            let executor = tokio::task::LocalSet::new();
            let started = executor
                .run_until(async {
                    aktor_main(local_setup(
                        local::clock::Embassy,
                        Duration::from_secs(5),
                        async |app| app.start(setup, ()).await,
                    ))
                    .await
                })
                .await;
            if setup_fails {
                let (_, report) = er_assert_err!(started);
                assert!(report.contains("primary setup"), "{report}");
                return ErTest::Ok(());
            }

            let app = started.er_test()?;
            let report = if mode.ends_with("queue") {
                drop(crash(&app).push());
                for _ in 0..2 {
                    drop(discard(&app, Broken(count.clone())).push());
                }

                let closed = executor.run_until(app.closed()).await;
                assert_eq!(at_end.load(Ordering::SeqCst), 2);
                closed.unwrap_err().1
            } else if mode.ends_with("cancelled") {
                drop(executor);
                app.closed().await.unwrap_err().1
            } else {
                executor.run_until(app.close_now()).await.unwrap_err().1
            };

            assert!(report.contains("independent destructor"), "{report}");
        } else {
            let hooks = mode.ends_with("hooks");
            let before = hooks.then(|| Broken(count.clone()));
            let after = hooks.then(|| Broken(count.clone()));
            let mut intervals = Vec::new();
            if mode.ends_with("intervals") {
                for _ in 0..2 {
                    let capture = Broken(count.clone());

                    intervals.push(AktorInterval::new(
                        Duration::from_secs(60),
                        move |_: AktorOnTaskState<()>| {
                            std::hint::black_box(&capture);
                            async {}
                        },
                    ));
                }
            }

            let setup = AktorNew {
                name: "teardown task".into(),
                kind: AktorKind::TokioTask {
                    stuck: AktorStuck::Cancel,
                    runtime: tokio::runtime::Handle::current(),
                },
                start: aktor::AktorStart::Ready(async || ()),
                end: (),
            }
            .hooks(AktorHooks {
                before_each: Some(Box::new(move |_: &mut (), _: AktorOperation| {
                    std::hint::black_box(&before);
                })),
                after_each: Some(Box::new(move |_: &mut (), _: AktorOperation| {
                    std::hint::black_box(&after);
                })),
                intervals,
                ..AktorHooks::NONE
            });

            let actors = aktor_main(main_setup(Duration::from_secs(5), async |app| {
                app.start(setup, ()).await
            }));
            let actors = actors.await.unwrap();
            let report = actors.close_now().await.unwrap_err().1;
            assert_eq!(
                report.matches("independent destructor").count(),
                2,
                "{report}"
            );
        }

        ErTest::Ok(())
    })?;

    Ok(())
}

#[aktor]
async fn discard(_: &mut (), _: Broken) {}

#[aktor]
async fn crash(_: &mut ()) {
    panic!("primary operation");
}
