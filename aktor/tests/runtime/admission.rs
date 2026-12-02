use super::*;
use er::*;
use std::time::Duration;

#[cfg(feature = "testing")]
#[tokio::test]
async fn stopping() -> ErTest {
    use std::sync::Arc;
    use tokio::sync::Notify;

    for mode in 0..4 {
        for cleanup_fails in [false, true] {
            let entered = Arc::new(Notify::new());
            let entering = entered.clone();
            let release = Arc::new(Notify::new());
            let released = release.clone();
            let actors = aktor_start(AktorSetup {
                actors: AktorNew {
                    name: "closing admission".into(),
                    kind: AktorKind::TokioThread(AktorStuck::Kill),
                    start: aktor::AktorStart::Ready(async || ()),
                    end: move |_| {
                        let entered = entered.clone();
                        let release = release.clone();

                        async move {
                            entered.notify_one();
                            release.notified().await;

                            if cleanup_fails {
                                Err(((), String::from("real cleanup failure")))
                            } else {
                                Ok(())
                            }
                        }
                    },
                    hooks: AktorHooks::NONE,
                    capacity: 32,
                },
                on_close: |_| {},
                grace: aktor::AktorGrace {
                    duration: Duration::from_secs(5),
                    stuck: aktor::AktorGroupStuck::KeepRunning,
                },
            });
            let (actors, _) = actors.await.er_test()?;

            assert_eq!(call(&actors, async |_| 85).await, 85);
            actors.close_now();
            let stopping = actors.wait_until_closed();
            entering.notified().await;

            let request = call(&actors, async |_| panic!("rejected operation ran"));
            let wait = Duration::from_millis(10);
            let pending = match mode {
                0 => tokio::time::timeout(wait, request).await.is_err(),
                1 => tokio::time::timeout(wait, request.send()).await.is_err(),
                2 => tokio::time::timeout(wait, request.cast()).await.is_err(),
                _ => matches!(request.timeout(wait).await, Err(AktorTimeoutError { .. })),
            };
            assert!(pending);
            released.notify_one();

            let report = stopping.await;

            assert_eq!(report.failed(), cleanup_fails);

            assert_eq!(
                report.to_string().matches("real cleanup failure").count(),
                usize::from(cleanup_fails)
            );
        }
    }

    Ok(())
}

#[cfg(feature = "local")]
#[tokio::test]
async fn local_stopping() -> ErTest {
    use std::sync::Arc;
    use tokio::sync::Notify;

    let executor = tokio::task::LocalSet::new();

    executor
        .run_until(async {
            for mode in 0..4 {
                for cleanup_fails in [false, true] {
                    let entered = Arc::new(Notify::new());
                    let entering = entered.clone();
                    let release = Arc::new(Notify::new());
                    let released = release.clone();
                    let actors = aktor_start(AktorSetup {
                        actors: AktorNew {
                            name: "local closure".into(),
                            kind: AktorKind::TokioLocal(&executor),
                            start: aktor::AktorStart::Ready(async || ()),
                            end: async move |_| {
                                entered.notify_one();
                                release.notified().await;

                                if cleanup_fails {
                                    Err(((), String::from("real cleanup failure")))
                                } else {
                                    Ok(())
                                }
                            },
                            hooks: AktorHooks::NONE,
                            capacity: 32,
                        },
                        on_close: |_| {},
                        grace: aktor::AktorGrace {
                            duration: Duration::from_secs(5),
                            stuck: aktor::AktorGroupStuck::KeepRunning,
                        },
                    });
                    let (actors, _) = actors.await.er_test()?;

                    actors.close_now();
                    let stopping = actors.wait_until_closed();
                    entering.notified().await;

                    let request = local::Request::new(
                        &actors,
                        aktor::operation::Operation {
                            name: "rejected",
                            caller: std::panic::Location::caller(),
                        },
                        async |_: &mut (), ()| panic!("rejected call ran"),
                        (),
                    );

                    let error = er_assert_err!(match mode {
                        0 => request.await,
                        1 => request.send().await.map(drop),
                        2 => request.cast().await,
                        _ => request.timeout(Duration::from_secs(1)).await.er_test()?,
                    });
                    assert_eq!(error.0, aktor::local::AktorDeliveryError);
                    released.notify_one();

                    let report = stopping.await;

                    assert_eq!(report.failed(), cleanup_fails);

                    assert_eq!(
                        report.to_string().matches("real cleanup failure").count(),
                        usize::from(cleanup_fails)
                    );
                }
            }

            ErTest::Ok(())
        })
        .await?;

    Ok(())
}

#[cfg(feature = "testing")]
#[tokio::test]
async fn retry() -> ErTest {
    let (actor, app) = thread_actor(0, 1).await;
    let release = hold(&actor).await;
    call(&actor, async |s| *s += 1).cast().await;

    let mut request = call(&actor, async |s| *s += 10);
    assert!(poll(&mut request).is_pending());
    release.send(()).er_test()?;
    request.cast().await;

    let release = hold(&actor).await;
    let mut submitted = call(&actor, async |s| *s += 100);
    assert!(poll(&mut submitted).is_pending());
    submitted.cast().await;
    release.send(()).er_test()?;

    assert_eq!(call(&actor, async |s| *s).await, 111);

    app.close_now();
    assert!(!app.wait_until_closed().await.failed());

    Ok(())
}

#[cfg(feature = "testing")]
#[tokio::test]
async fn consumed() -> ErTest {
    let (actor, app) = thread_actor((), 1).await;
    let mut request = call(&actor, async |_| ());
    (&mut request).await;

    assert!(panics(request.cast()).await);

    app.close_now();
    assert!(!app.wait_until_closed().await.failed());

    Ok(())
}

#[cfg(feature = "testing")]
fn stays_pending(future: impl core::future::Future) {
    use std::sync::Arc;
    use std::task::{Context, Wake, Waker};

    struct Closed;
    impl Wake for Closed {
        fn wake(self: Arc<Self>) {
            panic!("closed call scheduled another poll");
        }
    }

    let owner = Arc::new(Closed);
    let waker = Waker::from(owner.clone());
    let mut future = core::pin::pin!(future);
    assert!(
        future
            .as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    drop(waker);
    // Shutdown already joined the owner. A timer or a remaining producer would own the waker.
    assert_eq!(Arc::strong_count(&owner), 1);
}

#[cfg(feature = "testing")]
#[tokio::test]
async fn closed() -> ErTest {
    for release_first in [false, true] {
        let (actor, app) = thread_actor((), 1).await;
        let release = hold(&actor).await;
        let queued = call(&actor, async |_| ()).send().await;
        let mut waiting = call(&actor, async |_| ());
        assert!(poll(&mut waiting).is_pending());

        if release_first {
            release.send(()).er_test()?;
            queued.await;
            app.close_now();
            app.wait_until_closed().await.into_result().er_test()?;
        } else {
            app.close_now();
            let done = app.wait_until_closed();
            release.send(()).er_test()?;
            done.await.into_result().er_test()?;
        }

        stays_pending(waiting.send());
        app.close_now();
        assert!(!app.wait_until_closed().await.failed());
    }

    Ok(())
}

#[cfg(feature = "testing")]
#[tokio::test]
async fn reply() -> ErTest {
    let (actor, app) = thread_actor(3, 1).await;
    let release = hold(&actor).await;
    let first: message::Reply<Result<usize, String>> = call(&actor, async |s| Ok(*s)).send().await;

    let mut request = call(&actor, async |s| *s + 1);
    assert!(poll(&mut request).is_pending());
    release.send(()).er_test()?;
    let reply: message::Reply<usize> = request.send().await;

    assert_eq!(tokio::spawn(first).await.er_test()?, Ok(3));
    assert_eq!(tokio::spawn(reply).await.er_test()?, 4);

    app.close_now();
    assert!(!app.wait_until_closed().await.failed());

    Ok(())
}

#[cfg(feature = "testing")]
#[tokio::test]
async fn owner_failure() -> ErTest {
    let (release, closing) = tokio::sync::oneshot::channel();
    let group = aktor_start(AktorSetup {
        actors: support::thread_actor((), 1),
        on_close: async move |_| {
            closing.await.unwrap();
        },
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(5),
            stuck: AktorGroupStuck::KeepRunning,
        },
    });
    let (group, _) = group.await.er_test()?;
    let actor = &group;
    assert_eq!(
        call(actor, async |_| Err::<(), _>("domain")).await,
        Err("domain")
    );

    let reply = call(actor, async |_| -> () { panic!("operation failed") })
        .send()
        .await;
    release.send(()).er_test()?;
    let report = group.wait_until_closed().await;
    assert!(report.to_string().contains("operation failed"));
    stays_pending(reply);

    Ok(())
}

#[cfg(feature = "testing")]
#[tokio::test(flavor = "current_thread")]
async fn cooperative() -> ErTest {
    let (actor, app) = thread_actor(0, 1024).await;
    let sent = std::cell::Cell::new(0);

    let producer = async {
        for _ in 0..1024 {
            call(&actor, async |state| *state += 1).cast().await;
            sent.set(sent.get() + 1);
        }
    };
    let (_, observed) = tokio::join!(biased; producer, async { sent.get() });

    assert_eq!(call(&actor, async |s| *s).await, 1024);
    assert!(observed < 1024, "producer monopolised the executor");

    app.close_now();
    assert!(!app.wait_until_closed().await.failed());

    Ok(())
}

#[cfg(feature = "testing")]
#[tokio::test]
async fn stranded_turn() -> ErTest {
    let (ended, saved) = tokio::sync::oneshot::channel();
    let (app, _) = aktor_start(AktorSetup {
        actors: (
            AktorNew {
                name: "writer".into(),
                kind: AktorKind::TokioThread(AktorStuck::Leave),
                start: AktorStart::Ready(async || 0),
                end: move |state| ended.send(state).unwrap(),
                hooks: AktorHooks::NONE,
                capacity: 1,
            },
            support::thread_actor((), 1),
        ),
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(5),
            stuck: AktorGroupStuck::KeepRunning,
        },
    })
    .await
    .er_test()?;

    let dependency = app.1.clone();
    call(&app.0, async move |state| {
        *state = 85;
        let mut calls = futures_util::stream::FuturesUnordered::new();
        calls.push(call(&dependency, async |_| panic!("database crashed")));
        futures_util::StreamExt::next(&mut calls).await;
    })
    .cast()
    .await;

    let report = tokio::time::timeout(Duration::from_secs(2), app.wait_until_closed()).await?;
    let text = report.to_string();
    assert_eq!(saved.await?, 85);
    assert_eq!(
        text.matches("call stopped because its dependency closed")
            .count(),
        1,
        "{text}"
    );
    assert!(
        text.lines()
            .any(|line| line.contains(r#"name: "writer""#) && line.contains("AktorPhase::Call")),
        "{text}"
    );
    assert!(text.contains("admission.rs:"), "{text}");
    assert!(!text.contains("aktor/src/"), "{text}");
    Ok(())
}

#[cfg(feature = "testing")]
#[tokio::test]
async fn discarded_wait() -> ErTest {
    let (dead, dependency) = thread_actor((), 1).await;
    let mut retained = call(&dead, async |_| panic!("dead dependency"))
        .send()
        .await;
    assert!(dependency.wait_until_closed().await.failed());
    let (actor, app) = thread_actor((), 1).await;
    let (moved_on, ready) = tokio::sync::oneshot::channel();

    let reply = call(&actor, async move |_| {
        let timeout =
            tokio::time::timeout(Duration::from_millis(10), call(&dead, async |_| ())).await;
        assert!(timeout.is_err());
        assert!(retained.timeout(Duration::from_millis(10)).await.is_err());
        assert!(
            tokio::time::timeout(Duration::from_millis(10), &mut retained)
                .await
                .is_err()
        );
        moved_on.send(()).unwrap();
        aktor::aktor_stopping().stopped().await;
        tokio::task::yield_now().await;
        drop(retained);
        85
    })
    .send()
    .await;
    ready.await?;
    app.close_now();
    let closing = app.wait_until_closed();

    assert_eq!(
        tokio::time::timeout(Duration::from_secs(1), reply).await?,
        85
    );
    closing.await.into_result().er_test()?;
    Ok(())
}

#[cfg(feature = "testing")]
#[tokio::test]
async fn dependent_ends_first() -> ErTest {
    let (writer_done, mut before_db) = tokio::sync::oneshot::channel();
    let (writer_entered, writer_closing) = tokio::sync::oneshot::channel();
    let (saved, save) = tokio::sync::oneshot::channel();

    let (app, _) = aktor_start(AktorSetup {
        actors: (
            AktorNew {
                name: "database".into(),
                kind: AktorKind::TokioThread(AktorStuck::Leave),
                start: AktorStart::Ready(async || ()),
                end: move |_| before_db.try_recv().unwrap(),
                hooks: AktorHooks::NONE,
                capacity: 1,
            },
            AktorNew {
                name: "writer".into(),
                kind: AktorKind::TokioThread(AktorStuck::Leave),
                start: AktorStart::Ready(async || ()),
                end: async move |_| {
                    writer_entered.send(()).unwrap();
                    save.await.unwrap();
                    writer_done.send(()).unwrap();
                },
                hooks: AktorHooks::NONE,
                capacity: 1,
            },
        ),
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(5),
            stuck: AktorGroupStuck::KeepRunning,
        },
    })
    .await
    .er_test()?;

    app.close_now();
    let stopped = app.wait_until_closed();
    writer_closing.await?;
    saved.send(()).unwrap();
    stopped.await.into_result().er_test()?;
    Ok(())
}
