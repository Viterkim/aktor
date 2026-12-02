use super::*;
use er::*;
use std::rc::Rc;

#[derive(Er)]
pub struct DeviceLost;

async fn lose_device(_: Aktor<()>) -> ErResult<(), DeviceLost> {
    er_bail!(())
}

fn setup<A: aktor::setup::Member<Group = AktorGroup, Inputs = ()>>(
    actors: A,
    grace: Duration,
) -> AktorSetup<A, impl FnOnce(AktorShutdownReport), ()> {
    AktorSetup {
        actors,
        grace: aktor::AktorGrace {
            duration: grace,
            stuck: AktorGroupStuck::KeepRunning,
        },
        on_close: |_| {},
    }
}

fn members<A>(actors: A, grace: Duration) -> AktorRunnerSetup<A, impl FnOnce(AktorShutdownReport)> {
    AktorRunnerSetup {
        actors,
        grace,
        on_close: |_| {},
    }
}

#[tokio::test]
async fn stop() -> ErTest {
    // Holds a !Send Rc across awaits on its own thread.
    let parent = crate::support::runner_app().await;
    let capture = aktor_run(
        &parent,
        members(
            AktorNew {
                name: "capture".into(),
                kind: AktorKind::TokioThread(aktor::AktorStuck::Leave),
                start: AktorWork::run(
                    async move |_| {
                        let _local = Rc::new(42_u32);
                        core::future::pending::<()>().await
                    },
                    AktorJob::DropAtStop,
                ),
                end: (),
                hooks: AktorHooks::NONE,
                capacity: 1,
            },
            Duration::from_secs(5),
        ),
    );

    let (capture, _) = capture.await.er_test()?;

    capture.close_now();
    let closed: aktor::AktorClosed = capture.wait_until_closed();
    tokio::spawn(closed)
        .await
        .er_test()?
        .into_result()
        .er_test()?;

    assert!(capture.result().await.is_err());

    parent.close_now();
    parent.wait_until_closed().await.into_result().er_test()?;
    Ok(())
}

#[tokio::test]
async fn reports_error() -> ErTest {
    let (release, run) = tokio::sync::oneshot::channel();
    let parent = crate::support::runner_app().await;
    let encoder = aktor_run(
        &parent,
        members(
            AktorNew {
                name: "encoder".into(),
                kind: AktorKind::TokioThread(aktor::AktorStuck::Leave),
                start: AktorWork::run(
                    async move |actor| {
                        run.await.unwrap();
                        lose_device(actor).await
                    },
                    AktorJob::DropAtStop,
                ),
                end: (),
                hooks: AktorHooks::NONE,
                capacity: 1,
            },
            Duration::from_secs(5),
        ),
    );

    let (encoder, _) = encoder.await.er_test()?;
    release.send(()).er_test()?;
    let report = encoder.wait_until_closed().await;
    assert!(report.to_string().contains("DeviceLost"));

    parent.close_now();
    parent.wait_until_closed().await.into_result().er_test()?;
    Ok(())
}

#[tokio::test]
async fn keeps_error_type() -> ErTest {
    let parent = crate::support::runner_app().await;
    let (encoder, _) = aktor_run(
        &parent,
        members(
            AktorNew {
                name: "encoder".into(),
                kind: AktorKind::TokioThread(aktor::AktorStuck::Leave),
                start: AktorWork::run(lose_device, AktorJob::DropAtStop),
                end: (),
                hooks: AktorHooks::NONE,
                capacity: 1,
            },
            Duration::from_secs(5),
        ),
    )
    .await
    .er_test()?;

    let DeviceLost = encoder.result().await.er_test()?.unwrap_err();

    parent.close_now();
    parent.wait_until_closed().await.into_result().er_test()?;
    Ok(())
}

#[tokio::test]
#[should_panic(expected = "already taken")]
async fn result_twice() {
    let parent = crate::support::runner_app().await;
    let (runner, _) = aktor_run(
        &parent,
        members(
            AktorNew {
                name: "capture".into(),
                kind: AktorKind::TokioThread(aktor::AktorStuck::Leave),
                start: AktorWork::run(async |_| (), AktorJob::DropAtStop),
                end: (),
                hooks: AktorHooks::NONE,
                capacity: 1,
            },
            Duration::from_secs(5),
        ),
    )
    .await
    .unwrap();

    let _first = runner.result();
    let _second = runner.result();
}

#[tokio::test]
async fn result_waits_after_drop() -> ErTest {
    let app = support::runner_app().await;
    let (entered, entered_wait) = tokio::sync::oneshot::channel();
    let (runner, _) = aktor_run(
        &app,
        members(
            AktorNew {
                name: "capture".into(),
                kind: AktorKind::TokioThread(AktorStuck::Leave),
                start: AktorWork::run(
                    async move |_| {
                        entered.send(()).unwrap();
                        aktor_stopping().stopped().await;
                        ErOk::<_, DeviceLost>(42_u32)
                    },
                    AktorJob::FinishBeforeEnd,
                ),
                end: (),
                hooks: AktorHooks::NONE,
                capacity: 1,
            },
            Duration::from_secs(5),
        ),
    )
    .await
    .er_test()?;

    tokio::time::timeout(Duration::from_secs(5), entered_wait).await??;
    let done: AktorRunnerResult<_> = runner.result();
    let waiter = tokio::spawn(done);
    drop(runner);

    let result = tokio::time::timeout(Duration::from_secs(5), waiter).await??;
    assert_eq!(result??, 42);

    app.close_now();
    app.wait_until_closed().await.into_result().er_test()
}

#[tokio::test]
async fn spawn_while_closing() -> ErTest {
    let (entered, ending) = tokio::sync::oneshot::channel();
    let (release, held) = std::sync::mpsc::channel();
    let cache = AktorNew {
        name: "cache".into(),
        kind: AktorKind::TokioThread(aktor::AktorStuck::Leave),
        start: AktorStart::Ready(async || ()),
        end: (),
        hooks: AktorHooks::NONE,
        capacity: 1,
    };
    let flush = AktorNew {
        name: "flush".into(),
        kind: AktorKind::TokioThread(aktor::AktorStuck::Leave),
        start: AktorStart::Ready(async || ()),
        end: move |()| {
            entered.send(()).unwrap();
            held.recv().unwrap();
        },
        hooks: AktorHooks::NONE,
        capacity: 1,
    };
    let parent = crate::support::runner_app().await;
    let (runner, _) = aktor_run(&parent, members((cache, flush), Duration::from_secs(5)))
        .await
        .er_test()?;

    // The cache still serves calls while flush sits in its end.
    runner.close_now();
    ending.await.er_test()?;

    let receipt = runner.0.spawn(async {}, AktorJob::FinishBeforeEnd);
    assert!(matches!(receipt.await, Err((AktorJobError::Dropped, _))));

    release.send(()).er_test()?;
    runner.wait_until_closed().await.into_result().er_test()?;
    parent.close_now();
    parent.wait_until_closed().await.into_result().er_test()?;
    Ok(())
}

#[tokio::test]
async fn sibling_errors() -> ErTest {
    let (release, released) = tokio::sync::oneshot::channel();
    let first = AktorNew {
        name: "encoder".into(),
        kind: AktorKind::TokioThread(aktor::AktorStuck::Leave),
        start: AktorWork::run(
            async move |actor| {
                released.await.unwrap();
                lose_device(actor).await
            },
            AktorJob::DropAtStop,
        ),
        end: (),
        hooks: AktorHooks::NONE,
        capacity: 1,
    };
    let second = AktorNew {
        name: "encoder".into(),
        kind: AktorKind::TokioTask {
            stuck: aktor::AktorStuck::Leave,
            runtime: tokio::runtime::Handle::current(),
        },
        start: AktorStart::Ready(async || ()),
        end: |()| Err::<(), _>(("device lost", String::from("device lost"))),
        hooks: AktorHooks::NONE,
        capacity: 1,
    };
    let parent = crate::support::runner_app().await;
    let (app, _) = aktor_run(&parent, members((first, second), Duration::from_secs(5)))
        .await
        .er_test()?;
    release.send(()).er_test()?;

    let report = app.wait_until_closed().await.to_string();
    assert!(report.contains("DeviceLost") && report.contains("device lost"));

    parent.close_now();
    parent.wait_until_closed().await.into_result().er_test()?;
    Ok(())
}

#[tokio::test]
async fn panics() -> ErTest {
    let (closed, finished) = tokio::sync::oneshot::channel();
    let parent = crate::support::runner_app().await;
    let decoder = aktor_run(
        &parent,
        AktorRunnerSetup {
            actors: AktorNew {
                name: "decoder".into(),
                kind: AktorKind::TokioTask {
                    stuck: aktor::AktorStuck::Leave,
                    runtime: tokio::runtime::Handle::current(),
                },
                start: AktorWork::run(
                    async move |_| {
                        fn explode() {
                            panic!("decoder exploded")
                        }
                        explode()
                    },
                    AktorJob::DropAtStop,
                ),
                end: (),
                hooks: AktorHooks::NONE,
                capacity: 1,
            },
            grace: Duration::from_secs(5),
            on_close: move |report| closed.send(report).unwrap(),
        },
    );

    let (decoder, _) = decoder.await.er_test()?;
    assert!(decoder.result().await.is_err());
    assert!(
        finished
            .await
            .er_test()?
            .to_string()
            .contains("decoder exploded")
    );

    parent.close_now();
    parent.wait_until_closed().await.into_result().er_test()?;
    Ok(())
}

#[tokio::test]
async fn drop_stops_runner() -> ErTest {
    let (done, ended) = tokio::sync::oneshot::channel();
    let parent = crate::support::runner_app().await;
    let (runner, _) = aktor_run(
        &parent,
        members(
            AktorNew {
                name: "transient".into(),
                #[cfg(feature = "std_thread")]
                kind: AktorKind::StdThread(aktor::AktorStuck::Leave),
                #[cfg(not(feature = "std_thread"))]
                kind: AktorKind::TokioThread(aktor::AktorStuck::Leave),
                start: AktorStart::Ready(async || ()),
                end: move |()| done.send(()).unwrap(),
                capacity: 1,
                hooks: AktorHooks::NONE,
            },
            Duration::from_secs(1),
        ),
    )
    .await
    .er_test()?;
    drop(runner);
    tokio::time::timeout(Duration::from_secs(2), ended)
        .await?
        .er_test()?;
    parent.close_now();
    parent.wait_until_closed().await.into_result().er_test()?;
    Ok(())
}

#[tokio::test]
async fn runner_member_policy() -> ErTest {
    let parent = crate::support::runner_app().await;
    for stuck in [AktorStuck::Kill, AktorStuck::Leave] {
        let (release, held) = tokio::sync::oneshot::channel::<()>();
        let (runner, _) = aktor_run(
            &parent,
            members(
                AktorNew {
                    name: "flush".into(),
                    kind: AktorKind::TokioTask {
                        stuck,
                        runtime: tokio::runtime::Handle::current(),
                    },
                    start: AktorStart::Ready(async || ()),
                    end: async move |()| held.await.unwrap(),
                    capacity: 1,
                    hooks: AktorHooks::NONE,
                },
                Duration::from_millis(80),
            ),
        )
        .await
        .er_test()?;

        runner.close_now();
        let report = runner.wait_until_closed().await;
        assert!(report.failed(), "{report}");
        assert!(release.is_closed());
    }

    parent.close_now();
    parent.wait_until_closed().await.into_result().er_test()?;
    Ok(())
}

#[tokio::test]
async fn reports_late_flush() -> ErTest {
    let parent = crate::support::runner_app().await;
    let (sent, report) = tokio::sync::oneshot::channel();
    let (gpu, _) = aktor_run(
        &parent,
        AktorRunnerSetup {
            actors: AktorNew {
                name: "gpu".into(),
                kind: AktorKind::TokioThread(aktor::AktorStuck::Leave),
                start: AktorWork::run(
                    async |_| core::future::pending::<()>().await,
                    AktorJob::DropAtStop,
                ),
                end: async |()| {
                    tokio::task::yield_now().await;
                    Err::<(), _>(((), String::from("late flush failed")))
                },
                capacity: 1,
                hooks: AktorHooks::NONE,
            },
            grace: Duration::from_secs(1),
            on_close: move |report| sent.send(report).unwrap(),
        },
    )
    .await
    .er_test()?;

    let closed = gpu.wait_until_closed();
    drop(gpu);
    assert!(
        report
            .await
            .er_test()?
            .to_string()
            .contains("late flush failed")
    );
    drop(closed.await);
    parent.close_now();
    parent.wait_until_closed().await.into_result().er_test()?;
    Ok(())
}

#[tokio::test]
async fn leave_after_blocking_call() -> ErTest {
    let grace = Duration::from_millis(20);
    let (release, released) = std::sync::mpsc::channel();
    let (entered, blocking) = tokio::sync::oneshot::channel();

    let device = AktorNew {
        name: "gpu".into(),
        kind: AktorKind::TokioThread(aktor::AktorStuck::Leave),
        start: AktorWork::run(
            async move |_| {
                entered.send(()).unwrap();

                released.recv().unwrap();

                // The owner thread can open the cleanup gate only after this poll yields.
                let (release, released) = tokio::sync::oneshot::channel();
                tokio::spawn(async move { release.send(()).unwrap() });
                released.await.unwrap()
            },
            AktorJob::DropAtStop,
        ),
        end: (),
        hooks: AktorHooks::NONE,
        capacity: 1,
    };
    let parent = crate::support::runner_app().await;
    let gpu = aktor_run(&parent, members(device, grace));
    let (gpu, _) = gpu.await.er_test()?;
    blocking.await.er_test()?;
    gpu.close_now();
    let stopping = gpu.wait_until_closed();
    let report = tokio::time::timeout(Duration::from_secs(2), gpu.wait_until_closed()).await?;
    assert!(
        report
            .to_string()
            .contains("Thread left running at shutdown for gpu")
    );
    parent.close_now();
    let closing = parent.wait_until_closed();
    release.send(()).er_test()?;
    assert_eq!(stopping.await.to_string(), report.to_string());
    drop(gpu);

    closing.await.into_result().er_test()?;
    Ok(())
}

#[tokio::test]
async fn late_product() -> ErTest {
    let parent = crate::support::runner_app().await;
    let (entered, blocking) = tokio::sync::oneshot::channel();
    let (release, held) = std::sync::mpsc::channel();
    let (owner, owner_gone) = tokio::sync::oneshot::channel::<()>();
    let (gpu, _) = aktor_run(
        &parent,
        members(
            AktorNew {
                name: "gpu".into(),
                kind: AktorKind::TokioThread(aktor::AktorStuck::Leave),
                start: AktorWork::run(
                    async move |_| {
                        entered.send(()).unwrap();
                        held.recv().unwrap();
                        ErOk::<_, DeviceLost>(7_u32)
                    },
                    AktorJob::DropAtStop,
                ),
                end: (),
                hooks: AktorHooks {
                    intervals: vec![],
                    before_each: move |_: &mut (), _| {
                        let _owner = &owner;
                    },
                    after_each: (),
                },
                capacity: 1,
            },
            Duration::from_millis(20),
        ),
    )
    .await
    .er_test()?;

    blocking.await.er_test()?;
    gpu.close_now();
    gpu.wait_until_closed().await;

    // The work returns after its report froze. The owner drops its hooks only after leaving the
    // poll that saved the product or didn't.
    release.send(()).er_test()?;
    assert!(
        tokio::time::timeout(Duration::from_secs(2), owner_gone)
            .await?
            .is_err()
    );
    assert!(matches!(gpu.result().await, Err(AktorRunnerEnded)));

    parent.close_now();
    parent.wait_until_closed().await.into_result().er_test()?;
    Ok(())
}

#[tokio::test]
async fn finite_task_stops_sibling() -> ErTest {
    let (finish, finished) = tokio::sync::oneshot::channel();
    let (end, ended) = tokio::sync::oneshot::channel();
    let task = AktorNew {
        name: "task".into(),
        kind: AktorKind::TokioTask {
            stuck: aktor::AktorStuck::Leave,
            runtime: tokio::runtime::Handle::current(),
        },
        start: AktorWork::run(
            async move |_| {
                finished.await.unwrap();
                ErOk::<_, DeviceLost>(7_u32)
            },
            AktorJob::DropAtStop,
        ),
        end: (),
        hooks: AktorHooks::NONE,
        capacity: 1,
    };
    let sibling = AktorNew {
        name: "sibling".into(),
        #[cfg(feature = "std_thread")]
        kind: AktorKind::StdThread(aktor::AktorStuck::Leave),
        #[cfg(not(feature = "std_thread"))]
        kind: AktorKind::TokioThread(aktor::AktorStuck::Leave),
        start: AktorStart::Ready(async || ()),
        end: move |()| end.send(()).unwrap(),
        hooks: AktorHooks::NONE,
        capacity: 1,
    };

    let parent = crate::support::runner_app().await;
    let (runner, _) = aktor_run(&parent, members((task, sibling), Duration::from_secs(5)))
        .await
        .er_test()?;
    finish.send(()).er_test()?;

    let (value, ()) = runner.result().await.er_test()?;
    assert_eq!(value?, 7);
    ended.await.er_test()?;
    parent.close_now();
    parent.wait_until_closed().await.into_result().er_test()?;
    Ok(())
}

#[cfg(feature = "testing")]
#[tokio::test]
async fn app_closes_runners_before_database() -> ErTest {
    let (saved, rows) = tokio::sync::oneshot::channel();
    let (closed, runner_report) = tokio::sync::oneshot::channel();
    let (app, _) = aktor_start(setup(
        AktorNew {
            name: "database".into(),
            kind: AktorKind::TokioThread(AktorStuck::Leave),
            start: AktorStart::Ready(async || 0u32),
            end: move |rows| saved.send(rows).unwrap(),
            hooks: AktorHooks::NONE,
            capacity: 1,
        },
        Duration::from_secs(1),
    ))
    .await
    .er_test()?;

    let db = app.clone();
    let host = db.clone();
    let (writer, _) = call(&app, async move |_| {
        aktor_run(
            &host,
            AktorRunnerSetup {
                actors: AktorNew {
                    name: "writer".into(),
                    kind: AktorKind::TokioTask {
                        stuck: aktor::AktorStuck::Leave,
                        runtime: tokio::runtime::Handle::current(),
                    },
                    start: AktorStart::Ready(async || ()),
                    end: async move |_| {
                        tokio::spawn(async move { call(&db, async |rows| *rows += 1).await })
                            .await
                            .unwrap();
                        Err::<(), _>(((), String::from("writer close sentinel")))
                    },
                    hooks: AktorHooks::NONE,
                    capacity: 1,
                },
                grace: Duration::from_secs(10),
                on_close: move |report| closed.send(report).unwrap(),
            },
        )
        .await
    })
    .await
    .er_test()?;

    app.close_now();
    let report = app.wait_until_closed().await;
    assert_eq!(rows.await.er_test()?, 1);
    assert_eq!(
        runner_report
            .await?
            .to_string()
            .matches("writer close sentinel")
            .count(),
        1
    );
    report.into_result().er_test()?;
    drop(writer);

    Ok(())
}

#[tokio::test]
async fn refuses_start_after_close() -> ErTest {
    let app = crate::support::runner_app().await;
    app.close_now();
    app.wait_until_closed().await.into_result().er_test()?;
    let entered = std::sync::atomic::AtomicBool::new(false);
    let entered = std::sync::Arc::new(entered);
    let init = entered.clone();
    let rejected = aktor_run(
        &app,
        members(
            AktorNew {
                name: "too late".into(),
                kind: AktorKind::TokioThread(aktor::AktorStuck::Leave),
                start: AktorStart::Ready(async move || {
                    init.store(true, std::sync::atomic::Ordering::SeqCst)
                }),
                end: |()| {},
                hooks: AktorHooks::NONE,
                capacity: 1,
            },
            Duration::from_secs(1),
        ),
    )
    .await;
    assert!(matches!(rejected, Err((AktorStartError::Failed, _))));
    assert!(!entered.load(std::sync::atomic::Ordering::SeqCst));
    Ok(())
}

#[tokio::test]
async fn stuck_runner_leaves_database_time() -> ErTest {
    let (done, ended) = tokio::sync::oneshot::channel();
    let (app, _) = aktor_start(setup(
        AktorNew {
            name: "database".into(),
            kind: AktorKind::TokioThread(AktorStuck::Leave),
            start: AktorStart::Ready(async || ()),
            end: move |()| done.send(()).unwrap(),
            hooks: AktorHooks::NONE,
            capacity: 1,
        },
        Duration::from_millis(80),
    ))
    .await
    .er_test()?;

    let (release, held) = std::sync::mpsc::channel();
    let (writer, _) = aktor_run(
        &app,
        members(
            AktorNew {
                name: "writer".into(),
                kind: AktorKind::TokioThread(AktorStuck::Leave),
                start: AktorStart::Ready(async || ()),
                end: move |()| held.recv().unwrap(),
                hooks: AktorHooks::NONE,
                capacity: 1,
            },
            Duration::from_millis(90),
        ),
    )
    .await
    .er_test()?;

    app.close_now();
    let report = tokio::time::timeout(Duration::from_secs(2), app.wait_until_closed()).await?;
    assert!(
        report
            .to_string()
            .contains("Thread left running at shutdown for writer"),
        "{report}"
    );
    tokio::time::timeout(Duration::from_secs(2), ended)
        .await?
        .er_test()?;
    release.send(()).er_test()?;
    drop(writer);
    Ok(())
}

#[cfg(feature = "macros")]
#[tokio::test]
async fn admitted_reply_survives_close() -> ErTest {
    #[aktor]
    async fn read(state: &u32) -> Result<(), u32> {
        Err(*state)
    }

    let parent = crate::support::runner_app().await;
    let (runner, _) = aktor_run(
        &parent,
        members(
            AktorNew {
                name: "reader".into(),
                kind: AktorKind::TokioThread(aktor::AktorStuck::Leave),
                start: AktorStart::Ready(async || 7u32),
                end: (),
                hooks: AktorHooks::NONE,
                capacity: 1,
            },
            Duration::from_secs(1),
        ),
    )
    .await
    .er_test()?;

    let reply = read(&runner).send().await.er_test()?;
    runner.close_now();
    runner.wait_until_closed().await.into_result().er_test()?;
    assert_eq!(reply.await, Ok(Err(7)));
    parent.close_now();
    parent.wait_until_closed().await.into_result().er_test()?;
    Ok(())
}

#[tokio::test]
async fn work_finishes_after_stop() -> ErTest {
    let app = support::runner_app().await;
    let (entered, entered_wait) = tokio::sync::oneshot::channel();
    let (runner, _) = aktor_run(
        &app,
        members(
            AktorNew {
                name: "capture".into(),
                kind: AktorKind::TokioThread(AktorStuck::Leave),
                start: AktorWork::run(
                    async move |_| {
                        entered.send(()).unwrap();
                        aktor_stopping().stopped().await;
                        ErOk::<_, DeviceLost>(42_u32)
                    },
                    AktorJob::FinishBeforeEnd,
                ),
                end: (),
                hooks: AktorHooks::NONE,
                capacity: 1,
            },
            Duration::from_secs(1),
        ),
    )
    .await
    .er_test()?;

    tokio::time::timeout(Duration::from_secs(1), entered_wait).await??;
    runner.close_now();
    assert_eq!(runner.result().await??, 42);

    app.close_now();
    app.wait_until_closed().await.into_result().er_test()
}

#[tokio::test]
async fn work_is_cut_at_grace() -> ErTest {
    let app = support::runner_app().await;
    let (entered, entered_wait) = tokio::sync::oneshot::channel();
    let (alive, mut dropped) = tokio::sync::oneshot::channel::<()>();
    let (runner, _) = aktor_run(
        &app,
        members(
            AktorNew {
                name: "capture".into(),
                kind: AktorKind::TokioTask {
                    stuck: AktorStuck::Leave,
                    runtime: tokio::runtime::Handle::current(),
                },
                start: AktorWork::run(
                    async move |_| {
                        entered.send(()).unwrap();
                        core::future::pending::<()>().await;
                        drop(alive);
                    },
                    AktorJob::FinishBeforeEnd,
                ),
                end: (),
                hooks: AktorHooks::NONE,
                capacity: 1,
            },
            Duration::from_millis(50),
        ),
    )
    .await
    .er_test()?;

    tokio::time::timeout(Duration::from_secs(1), entered_wait).await??;
    runner.close_now();
    let report = tokio::time::timeout(Duration::from_secs(1), runner.wait_until_closed())
        .await?
        .to_string();
    assert_eq!(
        dropped.try_recv(),
        Err(tokio::sync::oneshot::error::TryRecvError::Closed)
    );
    assert!(
        report.contains("JobCut { spawned_at:") && report.contains("loop_actor.rs"),
        "{report}"
    );

    app.close_now();
    app.wait_until_closed().await.into_result().er_test()
}

#[tokio::test]
async fn stop_before_work_commits() -> ErTest {
    let app = support::runner_app().await;
    let (entered, initialized) = tokio::sync::oneshot::channel();
    let (closed, ended) = tokio::sync::oneshot::channel();
    let (run, mut ran) = tokio::sync::oneshot::channel::<()>();

    let startup = aktor_run(
        &app,
        AktorRunnerSetup {
            actors: (
                AktorNew {
                    name: "capture".into(),
                    kind: AktorKind::TokioThread(AktorStuck::Leave),
                    start: AktorWork::run(
                        move |_| {
                            run.send(()).unwrap();
                            core::future::pending::<()>()
                        },
                        AktorJob::FinishBeforeEnd,
                    ),
                    end: move |()| closed.send(()).unwrap(),
                    hooks: AktorHooks::NONE,
                    capacity: 1,
                },
                AktorNew {
                    name: "subscriber".into(),
                    kind: AktorKind::TokioThread(AktorStuck::Leave),
                    start: AktorStart::Ready(async move |_: Aktor<()>| entered.send(()).unwrap()),
                    end: (),
                    hooks: AktorHooks::NONE,
                    capacity: 1,
                },
            ),
            on_close: |_| {},
            grace: Duration::from_millis(100),
        },
    );

    tokio::time::timeout(Duration::from_secs(1), initialized).await??;
    app.close_now();
    tokio::time::timeout(Duration::from_secs(1), ended).await??;
    let Err((_, report)) = startup.await else {
        panic!("work committed after the parent had stopped");
    };
    assert!(!report.contains("JobCut"), "{report}");
    assert_eq!(
        ran.try_recv(),
        Err(tokio::sync::oneshot::error::TryRecvError::Closed)
    );

    app.wait_until_closed().await.into_result().er_test()
}
