use super::*;
use er::*;
use std::time::Duration;

#[cfg(feature = "testing")]
#[tokio::test]
async fn stopping() -> ErTest {
    use std::sync::Arc;
    use tokio::sync::Notify;

    for cleanup_fails in [false, true] {
        let entered = Arc::new(Notify::new());
        let entering = entered.clone();
        let release = Arc::new(Notify::new());
        let released = release.clone();
        let actor = AktorNew {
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
        };

        let actors = aktor_main(main_setup(Duration::from_secs(5), async |app| {
            app.start(actor, ()).await
        }))
        .await
        .er_test()?;

        assert_eq!(call(&actors, async |_| 85).await, 85);
        let stopping = actors.close_now();
        entering.notified().await;

        let request = call(&actors, async |_| panic!("rejected operation ran"));
        assert!(poll(request).is_pending());
        released.notify_one();

        let report = stopping.await;

        assert_eq!(report.failed(), cleanup_fails);

        assert_eq!(
            report.to_string().matches("real cleanup failure").count(),
            usize::from(cleanup_fails)
        );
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
            for cleanup_fails in [false, true] {
                let entered = Arc::new(Notify::new());
                let entering = entered.clone();
                let release = Arc::new(Notify::new());
                let released = release.clone();
                let actor = AktorNew {
                    name: "local closure".into(),
                    kind: AktorKind::TokioLocal {
                        executor: &executor,
                    },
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
                };

                let actors = aktor_main(main_setup(Duration::from_secs(5), async |app| {
                    app.start(actor, ()).await
                }))
                .await
                .er_test()?;

                let stopping = actors.close_now();
                entering.notified().await;

                let request = AktorLocalRequest::new(
                    &actors,
                    aktor::AktorOperation {
                        name: "rejected",
                        caller: std::panic::Location::caller(),
                    },
                    async |_: &mut (), ()| panic!("rejected call ran"),
                    (),
                );

                assert!(poll(request).is_pending());
                released.notify_one();

                let report = stopping.await;

                assert_eq!(report.failed(), cleanup_fails);

                assert_eq!(
                    report.to_string().matches("real cleanup failure").count(),
                    usize::from(cleanup_fails)
                );
            }

            ErTest::Ok(())
        })
        .await?;

    Ok(())
}

#[cfg(feature = "local")]
#[tokio::test]
async fn local_dead_wait() -> ErTest {
    use std::{cell::Cell, rc::Rc, sync::Arc};
    use tokio::sync::Notify;

    let executor = tokio::task::LocalSet::new();

    for job in [false, true] {
        executor
            .run_until(async {
                let ended = Rc::new(Cell::new(false));
                let ending = ended.clone();
                let gone = Arc::new(Notify::new());
                let going = gone.clone();
                let caller = AktorNew {
                    name: "caller".into(),
                    kind: AktorKind::TokioLocal {
                        executor: &executor,
                    },
                    start: aktor::AktorStart::Ready(async || ()),
                    end: move |()| ending.set(true),
                };
                let dependency = AktorNew {
                    name: "dependency".into(),
                    kind: AktorKind::TokioLocal {
                        executor: &executor,
                    },
                    start: aktor::AktorStart::Ready(async || ()),
                    end: move |()| going.notify_one(),
                };

                let app = aktor_main(main_setup(
                    Duration::from_secs(30),
                    async |app| -> Boot<_> {
                        let caller = app.start(caller, ()).await;
                        let dependency = app.start(dependency, ()).await;

                        Ok((caller, dependency))
                    },
                ))
                .await
                .er_test()?;

                let operation = aktor::AktorOperation {
                    name: "dead wait",
                    caller: std::panic::Location::caller(),
                };
                let dependency = app.1.clone();
                let dead = async move {
                    AktorLocalRequest::new(&dependency, operation, async |_: &mut (), ()| {}, ())
                        .await;
                };
                let release = Arc::new(Notify::new());
                let released = release.clone();

                let waiting = if job {
                    let job = app.0.spawn(
                        async move {
                            aktor_stopping().stopped().await;
                            dead.await;
                        },
                        AktorJob::FinishBeforeEnd,
                    );
                    drop(job);
                    None
                } else {
                    let call = AktorLocalRequest::new(
                        &app.0,
                        operation,
                        async move |_: &mut (), ()| {
                            released.notified().await;
                            dead.await;
                        },
                        (),
                    );
                    Some(call.push())
                };

                let closing = app.close_now();
                tokio::time::timeout(Duration::from_secs(5), gone.notified())
                    .await
                    .er_test()?;
                release.notify_one();

                tokio::time::timeout(Duration::from_secs(5), closing)
                    .await
                    .er_test()?;
                assert!(ended.get());
                drop(waiting);

                ErTest::Ok(())
            })
            .await?;
    }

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
    assert_eq!(Arc::strong_count(&owner), 1);
}

#[cfg(feature = "testing")]
#[tokio::test]
async fn closed() -> ErTest {
    for release_first in [false, true] {
        let (actor, app) = thread_actor((), 1).await;
        let release = hold(&actor).await;
        let mut queued = call(&actor, async |_| ());
        assert!(poll(&mut queued).is_pending());
        let mut waiting = call(&actor, async |_| ());
        assert!(poll(&mut waiting).is_pending());

        if release_first {
            release.send(()).er_test()?;
            queued.await;
            app.close_now().await.into_result().er_test()?;
        } else {
            let done = app.close_now();
            release.send(()).er_test()?;
            done.await.into_result().er_test()?;
        }

        stays_pending(waiting);
        app.close_now().await.into_result().er_test()?;
    }

    Ok(())
}

#[cfg(feature = "testing")]
#[tokio::test]
async fn reply() -> ErTest {
    let (actor, app) = thread_actor(3, 1).await;
    let release = hold(&actor).await;
    let first: AktorReply<Result<usize, String>> = call(&actor, async |s| Ok(*s)).push();

    let mut request = call(&actor, async |s| *s + 1);
    assert!(poll(&mut request).is_pending());
    release.send(()).er_test()?;

    assert_eq!(tokio::spawn(first).await.er_test()?, Ok(3));
    assert_eq!(tokio::spawn(request).await.er_test()?, 4);

    app.close_now().await.into_result().er_test()?;

    Ok(())
}

#[cfg(feature = "testing")]
#[tokio::test]
async fn owner_failure() -> ErTest {
    let (release, closing) = tokio::sync::oneshot::channel();
    let group = aktor_main(AktorMainSetup {
        start: async |app| app.start(support::thread_actor((), 1), ()).await,
        on_close: async move |_| {
            closing.await.unwrap();
        },
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(5),
            process: AktorProcess::KeepRunning,
        },
    })
    .await
    .er_test()?;
    let actor = &group;
    assert_eq!(
        call(actor, async |_| Err::<(), _>("domain")).await,
        Err("domain")
    );

    let reply = call(actor, async |_| -> () { panic!("operation failed") }).push();
    release.send(()).er_test()?;
    let report = group.wait_until_closed().await;
    assert!(report.to_string().contains("operation failed"));
    stays_pending(reply);

    Ok(())
}

#[cfg(feature = "testing")]
#[tokio::test]
async fn stranded_turn() -> ErTest {
    let (ended, saved) = tokio::sync::oneshot::channel();
    let writer = AktorNew {
        name: "writer".into(),
        kind: AktorKind::TokioThread(AktorStuck::Leave),
        start: AktorStart::Ready(async || 0),
        end: move |state| ended.send(state).unwrap(),
    };
    let dependency = support::thread_actor((), 1);
    let app = aktor_main(main_setup(Duration::from_secs(5), async |app| -> Boot<_> {
        let writer = app.start(writer, ()).await;
        let dependency = app.start(dependency, ()).await;

        Ok((writer, dependency))
    }))
    .await
    .er_test()?;

    let dependency = app.1.clone();
    drop(
        call(&app.0, async move |state| {
            *state = 85;
            let mut calls = futures_util::stream::FuturesUnordered::new();
            calls.push(call(&dependency, async |_| panic!("database crashed")));
            futures_util::StreamExt::next(&mut calls).await;
        })
        .push(),
    );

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
    Ok(())
}

#[cfg(feature = "testing")]
#[tokio::test]
async fn discarded_wait() -> ErTest {
    let (dead, dependency) = thread_actor((), 1).await;
    let mut retained = call(&dead, async |_| panic!("dead dependency")).push();
    assert!(dependency.wait_until_closed().await.failed());
    let (actor, app) = thread_actor((), 1).await;
    let (moved_on, ready) = tokio::sync::oneshot::channel();

    let reply = call(&actor, async move |_| {
        let timeout =
            tokio::time::timeout(Duration::from_millis(10), call(&dead, async |_| ())).await;
        assert!(timeout.is_err());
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
    .push();
    ready.await?;
    let closing = app.close_now();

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

    let database = AktorNew {
        name: "database".into(),
        kind: AktorKind::TokioThread(AktorStuck::Leave),
        start: AktorStart::Ready(async || ()),
        end: move |_| before_db.try_recv().unwrap(),
    };
    let writer = AktorNew {
        name: "writer".into(),
        kind: AktorKind::TokioThread(AktorStuck::Leave),
        start: AktorStart::Ready(async || ()),
        end: async move |_| {
            writer_entered.send(()).unwrap();
            save.await.unwrap();
            writer_done.send(()).unwrap();
        },
    };

    let app = aktor_main(main_setup(Duration::from_secs(5), async |app| -> Boot<_> {
        let database = app.start(database, ()).await;
        let writer = app.start(writer, ()).await;

        Ok((database, writer))
    }))
    .await
    .er_test()?;

    let stopped = app.close_now();
    writer_closing.await?;
    saved.send(()).unwrap();
    stopped.await.into_result().er_test()?;
    Ok(())
}
