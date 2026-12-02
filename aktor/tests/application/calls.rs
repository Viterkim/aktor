use super::*;
use std::sync::atomic::AtomicBool;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::time::Duration;
use tokio::sync::{Notify, mpsc, oneshot};

#[aktor]
async fn count(state: &u32) -> Result<u32, &'static str> {
    if *state == 0 {
        Err("ordinary query error")
    } else {
        Ok(*state)
    }
}

#[aktor]
async fn crash(_state: &mut u32, entered: Arc<Notify>, release: oneshot::Receiver<()>) {
    entered.notify_one();
    release.await.unwrap();
    panic!("owner failed");
}

struct Held(Arc<AtomicUsize>);
impl Drop for Held {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

#[tokio::test]
async fn shutdown() -> ErTest {
    for mode in ["reply", "drop", "cast"] {
        let disposed = Arc::new(AtomicUsize::new(0));
        let cleaned = Arc::new(AtomicBool::new(false));
        let continued = Arc::new(AtomicBool::new(false));
        let cleanup_disposed = disposed.clone();
        let cleanup_done = cleaned.clone();
        let (closed, closing) = oneshot::channel();
        let hook_cleaned = cleaned.clone();
        let actors = aktor_start(AktorSetup {
            actors: (
                AktorNew {
                    name: "application database".into(),
                    kind: AktorKind::TokioThread(AktorStuck::Kill),
                    start: aktor::AktorStart::Ready(async || 0_u32),
                    end: async move |_: u32| {
                        while cleanup_disposed.load(Ordering::SeqCst) != 4 {
                            tokio::task::yield_now().await;
                        }
                        cleanup_done.store(true, Ordering::SeqCst);
                        Err(((), String::from("cleanup report")))
                    },
                    hooks: AktorHooks::NONE,
                    capacity: 1,
                },
                support::thread_actor((), 3),
            ),
            on_close: move |report| {
                assert!(hook_cleaned.load(Ordering::SeqCst));
                closed.send(report).unwrap();
            },
            grace: aktor::AktorGrace {
                duration: Duration::from_secs(2),
                stuck: aktor::AktorGroupStuck::KeepRunning,
            },
        });
        let (actors, _) = actors.await.er_test()?;
        assert_eq!(count(&actors.0).await, Err("ordinary query error"));
        assert!(futures_util::FutureExt::now_or_never(actors.wait_until_closed()).is_none());
        let entered = Arc::new(Notify::new());
        let (release, released) = oneshot::channel();
        let mut reply = if mode == "cast" {
            crash(&actors.0, entered.clone(), released).cast().await;
            None
        } else {
            Some(crash(&actors.0, entered.clone(), released).send().await)
        };
        entered.notified().await;
        if mode == "drop" {
            drop(reply.take());
        }
        let (ready, mut started) = mpsc::channel(4);
        for index in 0..3 {
            let held = Held(disposed.clone());
            let handle = actors.0.clone();
            let ready = ready.clone();
            let reply = if index == 0 { reply.take() } else { None };
            let after = continued.clone();
            actors.1.spawn(
                async move {
                    let _held = held;
                    ready.send(()).await.unwrap();
                    if let Some(reply) = reply {
                        reply.await;
                    } else {
                        if count(&handle).await.is_err() {
                            return;
                        }
                    }
                    after.store(true, Ordering::SeqCst);
                },
                aktor::AktorJob::DropAtStop,
            );
        }
        let held = Held(disposed.clone());
        let handle = actors.0.clone();
        let after = continued.clone();
        let (external, _) = aktor_run(
            &actors,
            AktorRunnerSetup {
                actors: AktorNew {
                    name: "outside query".into(),
                    kind: AktorKind::TokioTask {
                        stuck: AktorStuck::Kill,
                        runtime: tokio::runtime::Handle::current(),
                    },
                    start: AktorWork::run(
                        async move |_: AktorTask<()>| {
                            let _held = held;
                            ready.send(()).await.unwrap();
                            if count(&handle).await.is_ok() {
                                after.store(true, Ordering::SeqCst);
                            }
                        },
                        AktorJob::DropAtStop,
                    ),
                    end: (),
                    capacity: 1,
                    hooks: AktorHooks::NONE,
                },
                grace: Duration::from_secs(1),
                on_close: |_| {},
            },
        )
        .await
        .er_test()?;
        for _ in 0..4 {
            started.recv().await.er_test()?;
        }
        release.send(()).er_test()?;
        let result = tokio::time::timeout(Duration::from_secs(4), closing)
            .await
            .er_test()?
            .er_test()?;
        external.wait_until_closed().await.into_result().er_test()?;
        assert!(!continued.load(Ordering::SeqCst));
        assert_eq!(disposed.load(Ordering::SeqCst), 4);
        assert!(result.to_string().contains("cleanup report"));
    }

    Ok(())
}

#[tokio::test]
async fn task_failure() -> ErTest {
    let started = aktor_start(AktorSetup {
        actors: support::thread_actor((), 1),
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(1),
            stuck: aktor::AktorGroupStuck::KeepRunning,
        },
    });
    let (started, _) = started.await.er_test()?;
    let completed = started.wait_until_closed();
    let group = &started;

    group.spawn::<(), _>(
        async { panic!("dependent task failed") },
        aktor::AktorJob::DropAtStop,
    );

    let report = tokio::time::timeout(Duration::from_secs(3), completed)
        .await
        .er_test()?;
    assert!(report.to_string().contains("dependent task failed"));

    Ok(())
}

#[tokio::test]
async fn callers() -> ErTest {
    let disposed = Arc::new(AtomicUsize::new(0));
    let (closed, closing) = oneshot::channel();
    let actors = aktor_start(AktorSetup {
        actors: AktorNew {
            name: "application cancellation".into(),
            kind: AktorKind::TokioThread(AktorStuck::Kill),
            start: aktor::AktorStart::Ready(async || 0_u32),
            end: (),
            hooks: AktorHooks::NONE,
            capacity: 32,
        },
        on_close: async move |report| {
            closed.send(report).unwrap();
        },
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(5),
            stuck: aktor::AktorGroupStuck::KeepRunning,
        },
    });
    let (actors, _) = actors.await.er_test()?;
    let (ready, started) = oneshot::channel();
    let hold = Held(disposed.clone());
    actors.spawn(
        async move {
            let _hold = hold;
            ready.send(()).unwrap();
            core::future::pending::<()>().await;
        },
        aktor::AktorJob::DropAtStop,
    );
    started.await.er_test()?;
    actors.close_now();
    assert!(!actors.wait_until_closed().await.failed());
    let report = tokio::time::timeout(Duration::from_secs(3), closing)
        .await
        .er_test()?
        .er_test()?;
    assert!(!report.failed(), "{report}");
    assert_eq!(disposed.load(Ordering::SeqCst), 1);

    Ok(())
}

#[tokio::test]
async fn group_task_order() -> ErTest {
    let (after, after_closed) = oneshot::channel();
    let (finished, mut done) = oneshot::channel();
    let actor = |end| AktorNew {
        name: "storage".into(),
        kind: AktorKind::TokioThread(AktorStuck::Kill),
        start: AktorStart::Ready(async || ()),
        end,
        hooks: AktorHooks::NONE,
        capacity: 1,
    };

    let started = aktor_start(AktorSetup {
        actors: (
            actor(async move |()| {
                done.try_recv().unwrap();
            }),
            AktorNew {
                name: "listener".into(),
                kind: AktorKind::TokioThread(AktorStuck::Kill),
                start: AktorStart::Ready(async || ()),
                end: async move |()| {
                    after.send(()).unwrap();
                },
                hooks: AktorHooks::NONE,
                capacity: 1,
            },
        ),
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(2),
            stuck: AktorGroupStuck::KeepRunning,
        },
    });
    let (started, _) = started.await.er_test()?;
    let group = &started.0;
    group.spawn(
        async move {
            after_closed.await.unwrap();
            finished.send(()).unwrap();
        },
        AktorJob::FinishBeforeEnd,
    );

    started.close_now();
    assert!(!started.wait_until_closed().await.failed());

    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn late_task_drop() -> ErTest {
    struct WaitForCleanup(std::sync::mpsc::Receiver<()>);
    impl Drop for WaitForCleanup {
        fn drop(&mut self) {
            self.0.recv_timeout(Duration::from_secs(5)).unwrap();
        }
    }

    for release_in_hook in [false, true] {
        let (release, waiting) = std::sync::mpsc::channel();
        let (sent, observed) = tokio::sync::oneshot::channel();
        let (end, hook) = if release_in_hook {
            (None, Some(release))
        } else {
            (Some(release), None)
        };
        let started = aktor_start(AktorSetup {
            actors: (
                support::thread_actor((), 1),
                AktorNew {
                    name: "storage".into(),
                    kind: AktorKind::TokioThread(AktorStuck::Kill),
                    start: AktorStart::Ready(async || ()),
                    end: async move |()| {
                        if let Some(release) = end {
                            release.send(()).unwrap();
                        }
                    },
                    capacity: 1,
                    hooks: AktorHooks::NONE,
                },
            ),
            on_close: move |report: AktorShutdownReport| {
                if let Some(release) = hook {
                    release.send(()).unwrap();
                }
                sent.send(report.to_string()).unwrap();
            },
            grace: aktor::AktorGrace {
                duration: Duration::from_millis(100),
                stuck: AktorGroupStuck::KeepRunning,
            },
        });
        let (started, _) = started.await.er_test()?;
        let hold = WaitForCleanup(waiting);
        started.0.spawn(
            async move {
                let _held = hold;
                core::future::pending::<()>().await;
            },
            AktorJob::DropAtStop,
        );

        started.close_now();
        let report = started.wait_until_closed().await;

        assert_eq!(report.to_string(), observed.await.er_test()?);
    }

    Ok(())
}

#[tokio::test]
async fn closed_waits_for_observer() -> ErTest {
    let observed = std::sync::Arc::new(std::sync::OnceLock::new());
    let callback = observed.clone();
    let (app, _) = aktor_start(AktorSetup {
        actors: support::thread_actor(0_u32, 1),
        on_close: async move |report: AktorShutdownReport| {
            tokio::task::yield_now().await;
            callback.set(report.to_string()).unwrap();
        },
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(1),
            stuck: AktorGroupStuck::KeepRunning,
        },
    })
    .await
    .er_test()?;

    fail_initial(&app).cast().await;
    let report = tokio::time::timeout(Duration::from_secs(2), app.wait_until_closed()).await?;
    assert_eq!(observed.get(), Some(&report.to_string()));
    Ok(())
}

#[aktor]
async fn fail_initial(_: &u32) {
    panic!("initial actor failure");
}

#[tokio::test]
async fn group_task_error() -> ErTest {
    let group = aktor_start(AktorSetup {
        actors: support::thread_actor((), 1),
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(1),
            stuck: AktorGroupStuck::KeepRunning,
        },
    });
    let (group, _) = group.await.er_test()?;
    group.spawn(
        async { Err::<(), _>(((), String::from("tenant error"))) },
        AktorJob::FinishBeforeEnd,
    );

    let report = group.wait_until_closed().await;
    assert_eq!(report.to_string().matches("tenant error").count(), 1);
    Ok(())
}
