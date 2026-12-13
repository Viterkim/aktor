use super::*;
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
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
        let (after, mut continued) = mpsc::unbounded_channel();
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
                },
                support::thread_actor((), 3),
            ),
            on_close: move |report| {
                assert!(hook_cleaned.load(Ordering::SeqCst));
                closed.send(report).unwrap();
            },
            grace: aktor::AktorGrace {
                duration: Duration::from_secs(2),
                process: aktor::AktorProcess::KeepRunning,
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
            let after = after.clone();
            actors.1.spawn(
                async move {
                    let _held = held;
                    ready.send(()).await.unwrap();

                    let result = if let Some(reply) = reply {
                        reply.await;
                        Ok(())
                    } else {
                        count(&handle).await.map(|_| ())
                    };
                    after.send(result).unwrap();
                },
                aktor::AktorJob::DropAtStop,
            );
        }
        let held = Held(disposed.clone());
        let handle = actors.0.clone();
        let (external, _) = aktor_run(
            &actors,
            AktorRunnerSetup {
                actors: AktorWorkNew {
                    name: "outside query".into(),
                    kind: AktorKind::TokioTask {
                        stuck: AktorStuck::Kill,
                        runtime: tokio::runtime::Handle::current(),
                    },
                    work: async move || {
                        let _held = held;
                        ready.send(()).await.unwrap();
                        after.send(count(&handle).await.map(|_| ())).unwrap();
                    },
                    job: AktorJob::DropAtStop,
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

        let reply = tokio::time::timeout(Duration::from_secs(5), continued.recv()).await?;
        assert_eq!(reply, None);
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
            process: aktor::AktorProcess::KeepRunning,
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
    let actors = aktor_start(AktorSetup {
        actors: AktorNew {
            name: "application cancellation".into(),
            kind: AktorKind::TokioThread(AktorStuck::Kill),
            start: aktor::AktorStart::Ready(async || 0_u32),
            end: (),
        },
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(5),
            process: aktor::AktorProcess::KeepRunning,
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

    let report = actors.close_now().await;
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
            },
        ),
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(2),
            process: AktorProcess::KeepRunning,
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

    assert!(!started.close_now().await.failed());

    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn late_task_drop() -> ErTest {
    struct WaitForCleanup {
        release: std::sync::mpsc::Receiver<()>,
        dropped: std::sync::mpsc::Sender<()>,
    }
    impl Drop for WaitForCleanup {
        fn drop(&mut self) {
            self.release.recv_timeout(Duration::from_secs(5)).unwrap();
            self.dropped.send(()).unwrap();
        }
    }

    for release_in_hook in [false, true] {
        let (release, waiting) = std::sync::mpsc::channel();
        let (dropped, finished) = std::sync::mpsc::channel();
        let (sent, observed) = oneshot::channel();
        let (end, hook, grace) = if release_in_hook {
            (None, Some(release), Duration::from_millis(100))
        } else {
            (Some(release), None, Duration::from_secs(5))
        };

        let started = aktor_start(AktorSetup {
            actors: (
                AktorNew {
                    name: "blocked task".into(),
                    kind: AktorKind::TokioThread(AktorStuck::Kill),
                    start: AktorStart::Ready(async || ()),
                    end: (),
                },
                AktorNew {
                    name: "storage".into(),
                    kind: AktorKind::TokioThread(AktorStuck::Kill),
                    start: AktorStart::Ready(async || ()),
                    end: async move |()| {
                        if let Some(release) = end {
                            release.send(()).unwrap();
                        }
                    },
                },
            ),
            on_close: move |report: AktorShutdownReport| {
                if let Some(release) = hook {
                    release.send(()).unwrap();
                }
                sent.send(report.to_string()).unwrap();
            },
            grace: aktor::AktorGrace {
                duration: grace,
                process: AktorProcess::KeepRunning,
            },
        });
        let (started, _) = started.await.er_test()?;

        let hold = WaitForCleanup {
            release: waiting,
            dropped,
        };
        started.0.spawn(
            async move {
                let _held = hold;
                core::future::pending::<()>().await;
            },
            AktorJob::DropAtStop,
        );

        let report = started.close_now().await.to_string();
        finished.recv_timeout(Duration::from_secs(5))?;

        if release_in_hook {
            assert!(report.contains("for blocked task"), "{report}");
        }
        assert_eq!(report, observed.await?);
    }

    Ok(())
}

#[tokio::test]
async fn closed_waits_for_observer() -> ErTest {
    let (entered, observed) = oneshot::channel();
    let (release, waiting) = oneshot::channel();
    let (app, _) = aktor_start(AktorSetup {
        actors: support::thread_actor(0_u32, 1),
        on_close: async move |_| {
            entered.send(()).unwrap();
            waiting.await.unwrap();
        },
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(5),
            process: AktorProcess::KeepRunning,
        },
    })
    .await
    .er_test()?;

    fail_initial(&app).cast().await;
    tokio::time::timeout(Duration::from_secs(10), observed).await??;

    let mut closed = app.wait_until_closed();
    assert!(support::poll(&mut closed).is_pending());

    release.send(()).er_test()?;
    tokio::time::timeout(Duration::from_secs(10), closed).await?;

    Ok(())
}

#[aktor]
async fn fail_initial(_: &u32) {
    panic!("initial actor failure");
}
