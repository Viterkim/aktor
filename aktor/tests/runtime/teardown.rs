use super::*;
use aktor::setup::closures::AktorIntervalLogic;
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
            "local queue",
            "local hooks",
            "cross queue",
            "cross hooks",
            "local cancelled",
            "cross cancelled",
            "task queue",
            "task hooks",
            "task before",
            "thread unpolled",
            "task latest before",
            "local intervals",
            "cross intervals",
            "task intervals",
            "local setup",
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
        let operation = operation::Operation {
            name: "primary",
            caller: std::panic::Location::caller(),
        };

        if mode == "thread unpolled" {
            let (handle, app) = thread_actor((), 1).await;
            let primary = std::panic::catch_unwind(AssertUnwindSafe(|| {
                let _request = task_discard(&handle, Broken(count)).into_future();
                panic!("caller failed");
            }))
            .unwrap_err();

            assert_eq!(primary.downcast_ref::<&str>(), Some(&"caller failed"));
            app.close_now();
            app.wait_until_closed().await;
            return ErTest::Ok(());
        }

        if mode.starts_with("local") {
            let (handle, mut owner) = local::channel::<(), (), ()>(3).unwrap();

            if mode.ends_with("queue") {
                local::Request::new(
                    &handle,
                    operation,
                    async |_: &mut (), ()| panic!("primary operation"),
                    (),
                )
                .cast()
                .await
                .unwrap();

                for _ in 0..2 {
                    local::Request::new(
                        &handle,
                        operation,
                        async |_: &mut (), _: Broken| {},
                        Broken(count.clone()),
                    )
                    .cast()
                    .await
                    .unwrap();
                }
            } else if mode.ends_with("intervals") {
                for _ in 0..2 {
                    let capture = Broken(count.clone());
                    let callback: Box<dyn AktorIntervalLogic<()>> = (async move |_: &mut ()| {
                        std::hint::black_box(&capture);
                    })
                    .into();

                    owner
                        .hooks
                        .intervals
                        .push(std::rc::Rc::new(std::cell::RefCell::new(Some(callback))));
                }

                drop(handle.shutdown());
            } else {
                let before = Broken(count.clone());
                let after = Broken(count.clone());

                owner.hooks.before_each = Some(Box::new(move |_, _| {
                    std::hint::black_box(&before);
                }));
                owner.hooks.after_each = Some(Box::new(move |_, _| {
                    std::hint::black_box(&after);
                }));
                drop(handle.shutdown());
            }

            let completion = owner.completion();

            if mode.ends_with("cancelled") {
                let payload =
                    std::panic::catch_unwind(AssertUnwindSafe(|| drop(owner))).unwrap_err();
                assert_eq!(
                    payload.downcast_ref::<&str>(),
                    Some(&"independent destructor")
                );

                let (error, report) = er_assert_err!((&completion).await);
                assert!(
                    matches!(&*error.cause, local::OwnerError::Cancelled),
                    "{report}"
                );
                assert_eq!(count.load(Ordering::SeqCst), 2);
                return ErTest::Ok(());
            }

            if mode.ends_with("setup") {
                let result = owner
                    .run_with(async || Err(((), "primary setup".into())), async |_| Ok(()))
                    .await;

                assert!(er_assert_err!(result).1.contains("primary setup"));
                let (error, report) = er_assert_err!((&completion).await);
                assert!(matches!(&*error.cause, local::OwnerError::Setup(())));
                assert!(report.contains("primary setup"));
                assert_eq!(count.load(Ordering::SeqCst), 2);
                return ErTest::Ok(());
            }

            let queued = mode.ends_with("queue");
            let dropped = count.clone();
            let payload = er_assert_err!(
                AssertUnwindSafe(owner.run((), async move |_| {
                    if queued {
                        assert_eq!(dropped.load(Ordering::SeqCst), 2);
                    }

                    Ok(())
                }))
                .catch_unwind()
                .await
            );

            assert_eq!(
                payload.downcast_ref::<&str>(),
                Some(&if mode.ends_with("queue") {
                    "primary operation"
                } else {
                    "independent destructor"
                })
            );
            let (error, report) = er_assert_err!((&completion).await);
            assert!(
                matches!(&*error.cause, local::OwnerError::Runner),
                "{report}"
            );
        } else if mode.starts_with("cross") {
            let (handle, mut owner) = cross_core::channel::<()>(3).unwrap();

            if mode.ends_with("queue") {
                crash(&handle).cast().await.unwrap();

                for _ in 0..2 {
                    task_discard(&handle, Broken(count.clone()))
                        .cast()
                        .await
                        .unwrap();
                }
            } else if mode.ends_with("intervals") {
                let mut intervals = Vec::new();

                for _ in 0..2 {
                    let capture = Broken(count.clone());
                    let callback: Box<dyn AktorIntervalLogic<()>> = (async move |_: &mut ()| {
                        std::hint::black_box(&capture);
                    })
                    .into();

                    intervals.push(AktorInterval::new(Duration::from_secs(60), callback));
                }

                owner.set_intervals(intervals);
                drop(handle.shutdown());
            } else {
                let before = Broken(count.clone());
                let after = Broken(count.clone());

                owner.hooks.before_each = Some(Box::new(move |_, _| {
                    std::hint::black_box(&before);
                }));
                owner.hooks.after_each = Some(Box::new(move |_, _| {
                    std::hint::black_box(&after);
                }));
                drop(handle.shutdown());
            }

            if mode.ends_with("cancelled") {
                let payload =
                    std::panic::catch_unwind(AssertUnwindSafe(|| drop(owner))).unwrap_err();
                assert_eq!(
                    payload.downcast_ref::<&str>(),
                    Some(&"independent destructor")
                );

                er_assert_err!(
                    handle.completion().await,
                    cross_core::OwnerError::Completion
                );
                assert_eq!(count.load(Ordering::SeqCst), 2);
                return ErTest::Ok(());
            }

            if mode.ends_with("setup") {
                let result = owner
                    .run_with(
                        async || Err((cross_core::OwnerError::Setup, "primary setup".into())),
                        async |_| Ok(()),
                    )
                    .await;

                assert!(er_assert_err!(result).1.contains("primary setup"));
                let (error, report) = er_assert_err!(handle.completion().await);
                assert!(matches!(error, cross_core::OwnerError::Completion));
                assert!(report.contains("primary setup"));
                assert_eq!(count.load(Ordering::SeqCst), 2);
                return ErTest::Ok(());
            }

            let queued = mode.ends_with("queue");
            let dropped = count.clone();
            let payload = er_assert_err!(
                AssertUnwindSafe(owner.run_with(
                    async || Ok(()),
                    async move |_| {
                        if queued {
                            assert_eq!(dropped.load(Ordering::SeqCst), 2);
                        }

                        Ok(())
                    },
                ))
                .catch_unwind()
                .await
            );

            assert_eq!(
                payload.downcast_ref::<&str>(),
                Some(&if mode.ends_with("queue") {
                    "primary operation"
                } else {
                    "independent destructor"
                })
            );
            er_assert_err!(
                handle.completion().await,
                cross_core::OwnerError::Completion
            );
        } else {
            let before = (mode.ends_with("hooks") || mode.ends_with("before"))
                .then(|| Broken(count.clone()));
            let after = mode.ends_with("hooks").then(|| Broken(count.clone()));
            let panic_before = mode.ends_with("before");
            let mut setup = AktorNew {
                name: "teardown task".into(),
                kind: AktorKind::TokioTask {
                    stuck: AktorStuck::Kill,
                    runtime: tokio::runtime::Handle::current(),
                },
                start: aktor::AktorStart::Ready(async || ()),
                end: (),
                hooks: AktorHooks {
                    before_each: move |_: &mut (), _: operation::Operation| {
                        std::hint::black_box(&before);
                        if panic_before {
                            panic!("primary hook");
                        }
                    },
                    after_each: move |_: &mut (), _: operation::Operation| {
                        std::hint::black_box(&after);
                    },
                    intervals: Vec::new(),
                },
                capacity: 3,
            };

            if mode.ends_with("intervals") {
                for _ in 0..2 {
                    let capture = Broken(count.clone());

                    setup.hooks.intervals.push(AktorInterval::new(
                        Duration::from_secs(60),
                        move |_: AktorTaskState<()>| {
                            std::hint::black_box(&capture);
                            async {}
                        },
                    ));
                }
            }

            let actors = aktor_start(AktorSetup {
                actors: setup,
                on_close: |_| {},
                grace: aktor::AktorGrace {
                    duration: Duration::from_secs(5),
                    stuck: aktor::AktorGroupStuck::KeepRunning,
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
