use super::*;
use er::*;
use std::{
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::SeqCst},
    },
};

#[derive(Er)]
pub struct DeviceLost;

async fn lose_device() -> ErResult<(), DeviceLost> {
    er_bail!(())
}

#[tokio::test]
async fn stop() -> ErTest {
    let parent = crate::support::runner_app().await;
    let runner = empty_runner(&parent, Duration::from_secs(5));
    let capture = aktor_thread_async(
        &runner,
        thread("capture", AktorAtStop::CanBeCut),
        async |_| {
            let _local = Rc::new(42_u32);
            core::future::pending::<()>().await
        },
        |went| went,
    );

    runner.close_now().await.er_test()?;
    assert_eq!(capture.result().await, AktorWent::Stopped);

    parent.close_now().await.er_test()?;
    Ok(())
}

#[tokio::test]
async fn early_work_error() -> ErTest {
    let app = support::runner_app().await;
    let (sent, failed) = tokio::sync::oneshot::channel();

    let runner = aktor_runner(
        &app,
        runner_setup(Duration::from_secs(5), async |runner| {
            let encoder = aktor_task(
                runner,
                task("encoder", AktorAtStop::CanBeCut),
                async move |_| {
                    sent.send(()).unwrap();
                    lose_device().await
                },
                |went| went,
            );
            failed.await.unwrap();

            encoder
        }),
    )
    .await
    .er_test()?;

    let went = runner.result().await;
    assert!(matches!(went, AktorWent::Failed(DeviceLost, _)));
    app.close_now().await.er_test()?;
    Ok(())
}

#[tokio::test]
async fn result_waits_after_drop() -> ErTest {
    let app = support::runner_app().await;
    let setup = AktorThreadAsyncSetup {
        life: AktorLife::UntilDropped,
        ..thread("capture", AktorAtStop::MustFinish)
    };
    let capture = aktor_thread_async(
        &app,
        setup,
        async |stop: AktorStopping| {
            stop.stopped().await;
            ErOk::<_, DeviceLost>(42_u32)
        },
        |went| went,
    );

    drop(capture.result());
    let done: AktorWorkReply<_> = capture.result();
    let waiter = tokio::spawn(done);
    drop(capture);

    let went = tokio::time::timeout(Duration::from_secs(5), waiter).await??;
    assert!(matches!(went, AktorWent::Done(42)));

    app.close_now().await.er_test()?;
    Ok(())
}

#[tokio::test]
async fn spawn_while_closing() -> ErTest {
    let (entered, ending) = tokio::sync::oneshot::channel();
    let (release, held) = std::sync::mpsc::channel();
    let cache = AktorNew {
        name: "cache".into(),
        kind: AktorKind::TokioThread {
            stuck: aktor::AktorStuck::Leave,
        },
        start: AktorStart::Ready(async || ()),
        end: (),
    };
    let flush = AktorNew {
        name: "flush".into(),
        kind: AktorKind::TokioThread {
            stuck: aktor::AktorStuck::Leave,
        },
        start: AktorStart::Ready(async || ()),
        end: move |()| {
            entered.send(()).unwrap();
            held.recv().unwrap();
        },
    };
    let parent = crate::support::runner_app().await;
    let runner = aktor_runner(
        &parent,
        runner_setup(Duration::from_secs(5), async |runner| {
            let cache = runner.start(cache, ()).await;
            let flush = runner.start(flush, ()).await;

            (cache, flush)
        }),
    )
    .await
    .er_test()?;

    let closing = runner.close_now();
    ending.await.er_test()?;

    let refresh = runner.0.spawn(async {}, AktorAtStop::CanBeCut);
    assert!(matches!(refresh.await, Err((AktorJobError::Stopped, _))));
    let save = runner
        .0
        .spawn(async { AktorDone(85) }, AktorAtStop::MustFinish);

    release.send(()).er_test()?;
    assert_eq!(save.await.er_test()?, 85);
    closing.await.er_test()?;
    parent.close_now().await.er_test()?;
    Ok(())
}

#[tokio::test]
async fn sibling_errors() -> ErTest {
    let (release, released) = tokio::sync::oneshot::channel();
    let second = AktorNew {
        name: "encoder".into(),
        kind: AktorKind::TokioTask {
            stuck: aktor::AktorStuck::Leave,
            runtime: tokio::runtime::Handle::current(),
        },
        start: AktorStart::Ready(async || ()),
        end: |()| Err::<(), _>(("device lost", String::from("device lost"))),
    };
    let parent = crate::support::runner_app().await;
    let app = aktor_runner(
        &parent,
        runner_setup(Duration::from_secs(5), async |runner| {
            let first = aktor_thread_async(
                runner,
                thread("encoder", AktorAtStop::CanBeCut),
                async move |_| {
                    released.await.unwrap();
                    lose_device().await
                },
                |went| went,
            );
            runner.start(second, ()).await;

            first
        }),
    )
    .await
    .er_test()?;
    release.send(()).er_test()?;

    drop(app.result().await);
    let report = app.closed().await.unwrap_err().1;
    assert!(
        report.contains("DeviceLost") && report.contains("device lost"),
        "{report}"
    );

    parent.close_now().await.er_test()?;
    Ok(())
}

#[tokio::test]
async fn panics() -> ErTest {
    let app = support::runner_app().await;
    let runner = empty_runner(&app, Duration::from_secs(5));
    let decoder = aktor_task(
        &runner,
        task("decoder", AktorAtStop::CanBeCut),
        async |_| -> Result<(), DeviceLost> { panic!("decoder exploded") },
        |went| went,
    );

    assert!(matches!(decoder.result().await, AktorWent::Crashed(_)));
    let report = runner.closed().await.unwrap_err().1;
    assert!(report.contains("decoder exploded"), "{report}");

    app.close_now().await.er_test()?;
    Ok(())
}

#[tokio::test]
async fn drop_stops_runner() -> ErTest {
    let (done, ended) = tokio::sync::oneshot::channel();
    let parent = crate::support::runner_app().await;
    let actor = AktorNew {
        name: "transient".into(),
        kind: AktorKind::TokioThread {
            stuck: aktor::AktorStuck::Leave,
        },
        start: AktorStart::Ready(async || ()),
        end: move |()| done.send(()).unwrap(),
    };

    let runner = aktor_runner(
        &parent,
        runner_setup(Duration::from_secs(1), async |runner| {
            runner.start(actor, ()).await
        }),
    )
    .await
    .er_test()?;
    drop(runner);
    tokio::time::timeout(Duration::from_secs(2), ended)
        .await?
        .er_test()?;
    parent.close_now().await.er_test()?;
    Ok(())
}

#[tokio::test]
async fn runner_member_policy() -> ErTest {
    let parent = crate::support::runner_app().await;
    let grace = Duration::from_secs(1);

    for stuck in [AktorStuck::Cancel, AktorStuck::Leave] {
        let (flushed, flush_end) = tokio::sync::oneshot::channel();
        let (saved, database_end) = tokio::sync::oneshot::channel();
        let database = AktorNew {
            name: "database".into(),
            kind: AktorKind::TokioTask {
                stuck: AktorStuck::Cancel,
                runtime: tokio::runtime::Handle::current(),
            },
            start: AktorStart::Ready(async || ()),
            end: move |()| saved.send(()).unwrap(),
        };
        let flush = AktorNew {
            name: "flush".into(),
            kind: AktorKind::TokioTask {
                stuck,
                runtime: tokio::runtime::Handle::current(),
            },
            start: AktorStart::Ready(async || ()),
            end: async move |()| {
                tokio::time::sleep(grace * 2).await;
                flushed.send(()).unwrap();
            },
        };

        let runner = aktor_runner(
            &parent,
            runner_setup(grace, async |runner| {
                let database = runner.start(database, ()).await;
                let flush = runner.start(flush, ()).await;

                (database, flush)
            }),
        )
        .await
        .er_test()?;

        let closed = runner.close_now().await;
        let flushed = tokio::time::timeout(Duration::from_secs(30), flush_end).await?;
        let saved = tokio::time::timeout(Duration::from_secs(5), database_end).await?;
        assert_eq!(
            (flushed.is_ok(), saved.is_ok()),
            (stuck == AktorStuck::Leave, true),
            "{closed:?}"
        );
    }

    parent.close_now().await.er_test()?;
    Ok(())
}

#[tokio::test]
async fn reports_late_flush() -> ErTest {
    let parent = crate::support::runner_app().await;
    let (sent, report) = tokio::sync::oneshot::channel();
    let actor = AktorNew {
        name: "gpu".into(),
        kind: AktorKind::TokioThread {
            stuck: aktor::AktorStuck::Leave,
        },
        start: AktorStart::Ready(async || ()),
        end: async |()| {
            tokio::task::yield_now().await;
            Err::<(), _>(((), String::from("late flush failed")))
        },
    };

    let gpu = aktor_runner(
        &parent,
        AktorRunnerSetup {
            start: async |runner| runner.start(actor, ()).await,
            on_close: AktorOnClose::Tell(Box::new(move |closed| sent.send(closed).unwrap())),
            grace: AktorGrace::Own(Duration::from_secs(1)),
        },
    )
    .await
    .er_test()?;

    let closed = gpu.closed();
    drop(gpu);
    let report = report.await.er_test()?.unwrap_err().1;
    assert!(report.contains("late flush failed"), "{report}");
    drop(closed.await);
    parent.close_now().await.er_test()?;
    Ok(())
}

#[tokio::test]
async fn leave_after_blocking_call() -> ErTest {
    let app = support::runner_app().await;
    let runner = empty_runner(&app, Duration::from_millis(20));
    let (release, released) = std::sync::mpsc::channel::<()>();
    let (owner, owner_gone) = tokio::sync::oneshot::channel::<()>();
    let (entered, blocking) = tokio::sync::oneshot::channel();
    let ends = Arc::new(AtomicUsize::new(0));

    let ended = ends.clone();
    let gpu = aktor_thread_async(
        &runner,
        thread("gpu", AktorAtStop::CanBeCut),
        async move |_| {
            let _owner = owner;
            entered.send(()).unwrap();
            let _ = released.recv();
            ErOk::<_, DeviceLost>(7_u32)
        },
        move |went| {
            ended.fetch_add(1, SeqCst);
            went
        },
    );
    blocking.await.er_test()?;

    assert_eq!(gpu.close_now().await, AktorGone::StillRunning);
    let (error, report) = runner.close_now().await.unwrap_err();
    assert_eq!(error.still_running, ["gpu"], "{report}");
    assert!(matches!(gpu.result().await, AktorWent::StillRunning(_)));

    drop(release);
    assert!(
        tokio::time::timeout(Duration::from_secs(2), owner_gone)
            .await?
            .is_err()
    );
    app.close_now().await.er_test()?;
    assert_eq!(ends.load(SeqCst), 1);
    Ok(())
}

#[tokio::test]
async fn stuck_end_after_a_stuck_body() -> ErTest {
    let app = support::runner_app().await;
    let runner = empty_runner(&app, Duration::from_millis(20));
    let (release, released) = std::sync::mpsc::channel::<()>();
    let (keep, kept) = std::sync::mpsc::channel::<()>();
    let (entered, blocking) = tokio::sync::oneshot::channel();

    let gpu = aktor_thread_async(
        &runner,
        thread("gpu", AktorAtStop::CanBeCut),
        async move |_| {
            entered.send(()).unwrap();
            let _ = released.recv();
        },
        move |_| {
            let _ = kept.recv();
        },
    );
    blocking.await.er_test()?;

    let (error, report) = runner.close_now().await.unwrap_err();
    assert_eq!(error.still_running, ["gpu"], "{report}");

    drop((release, keep));
    gpu.wait_until_closed().await;
    Ok(())
}

#[cfg(feature = "testing")]
#[tokio::test]
async fn app_closes_runners_before_database() -> ErTest {
    let (saved, rows) = tokio::sync::oneshot::channel();
    let actor = AktorNew {
        name: "database".into(),
        kind: AktorKind::TokioThread {
            stuck: AktorStuck::Leave,
        },
        start: AktorStart::Ready(async || 0u32),
        end: move |rows| saved.send(rows).unwrap(),
    };

    let app = aktor_main(main_setup(Duration::from_secs(1), async |app| {
        app.start(actor, ()).await
    }))
    .await
    .er_test()?;

    let db = app.clone();
    let host = (*app).clone();
    let writer = call(&app, async move |_| {
        let actor = AktorNew {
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
            },
        };

        aktor_runner(
            &host,
            runner_setup(Duration::from_secs(10), async |runner| {
                runner.start(actor, ()).await
            }),
        )
        .await
    })
    .await
    .er_test()?;

    app.close_now().await.er_test()?;
    assert_eq!(rows.await.er_test()?, 1);
    drop(writer);

    Ok(())
}

#[tokio::test]
async fn refuses_start_after_close() -> ErTest {
    let app = crate::support::runner_app().await;
    app.close_now().await.er_test()?;

    let actor = support::thread_actor((), 1);
    let rejected = aktor_runner(
        &app,
        runner_setup(Duration::from_secs(1), async |runner| {
            runner.start(actor, ()).await
        }),
    )
    .await;
    assert!(matches!(rejected, Err((AktorStartError::Stopped, _))));
    Ok(())
}

#[tokio::test]
async fn stuck_runner_leaves_database_time() -> ErTest {
    let (done, ended) = tokio::sync::oneshot::channel();
    let actor = AktorNew {
        name: "database".into(),
        kind: AktorKind::TokioThread {
            stuck: AktorStuck::Leave,
        },
        start: AktorStart::Ready(async || ()),
        end: move |()| done.send(()).unwrap(),
    };

    let setup = main_setup(Duration::from_secs(5), async |app| {
        app.start(actor, ()).await
    });
    let app = aktor_main(setup).await.er_test()?;

    let (release, held) = std::sync::mpsc::channel();
    let actor = AktorNew {
        name: "writer".into(),
        kind: AktorKind::TokioThread {
            stuck: AktorStuck::Leave,
        },
        start: AktorStart::Ready(async || ()),
        end: move |()| held.recv().unwrap(),
    };

    let writer = aktor_runner(
        &app,
        runner_setup(Duration::from_secs(6), async |runner| {
            runner.start(actor, ()).await
        }),
    )
    .await
    .er_test()?;

    let (error, report) = tokio::time::timeout(Duration::from_secs(30), app.close_now())
        .await?
        .unwrap_err();
    assert_eq!(error.still_running, ["writer"], "{report}");
    tokio::time::timeout(Duration::from_secs(5), ended)
        .await?
        .er_test()?;
    release.send(()).er_test()?;
    drop(writer);
    Ok(())
}

#[tokio::test]
async fn runner_keeps_its_own_grace() -> ErTest {
    let app = aktor_main(main_setup(Duration::from_millis(50), async |_| {}))
        .await
        .er_test()?;
    let (saved, end) = tokio::sync::oneshot::channel();
    let writer = AktorNew {
        name: "writer".into(),
        kind: AktorKind::TokioThread {
            stuck: AktorStuck::Cancel,
        },
        start: AktorStart::Ready(async || ()),
        end: async move |()| {
            tokio::time::sleep(Duration::from_millis(500)).await;
            saved.send(()).unwrap();
        },
    };
    let runner = aktor_runner(
        &app,
        runner_setup(Duration::from_secs(10), async |runner| {
            runner.start(writer, ()).await
        }),
    )
    .await
    .er_test()?;

    app.close_now().await.er_test()?;
    end.await.er_test()?;
    drop(runner);
    Ok(())
}

#[tokio::test]
async fn both_stuck_in_main_report() -> ErTest {
    let app = crate::support::runner_app().await;
    let (release_first, first) = std::sync::mpsc::channel::<()>();
    let (release_second, second) = std::sync::mpsc::channel::<()>();
    let actor = |name: &str| AktorNew {
        name: name.into(),
        kind: AktorKind::TokioThread {
            stuck: AktorStuck::Cancel,
        },
        start: AktorStart::Ready(async || ()),
        end: (),
    };

    let runner = aktor_runner(
        &app,
        runner_setup(Duration::from_millis(100), async |runner| {
            let first = runner.start(actor("first"), ()).await;
            let second = runner.start(actor("second"), ()).await;

            (first, second)
        }),
    )
    .await
    .er_test()?;

    let (began, mut running) = tokio::sync::mpsc::unbounded_channel();
    let block = |held: std::sync::mpsc::Receiver<()>| {
        let began = began.clone();
        async move {
            let _ = began.send(());
            let _ = held.recv();
        }
    };
    let first = runner.0.spawn(block(first), AktorAtStop::MustFinish);
    let second = runner.1.spawn(block(second), AktorAtStop::MustFinish);

    // On a busy machine the close can be over before a thread gets to its work.
    for _ in 0..2 {
        running.recv().await.er_test()?;
    }

    let report = app.close_now().await.unwrap_err().1;
    drop((release_first, release_second, first, second));

    for name in ["first", "second"] {
        let left = format!("left running at shutdown for {name}");
        assert_eq!(report.matches(&left).count(), 1, "{report}");
    }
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
    let actor = AktorNew {
        name: "reader".into(),
        kind: AktorKind::TokioThread {
            stuck: aktor::AktorStuck::Leave,
        },
        start: AktorStart::Ready(async || 7u32),
        end: (),
    };

    let runner = aktor_runner(
        &parent,
        runner_setup(Duration::from_secs(1), async |runner| {
            runner.start(actor, ()).await
        }),
    )
    .await
    .er_test()?;

    let reply = read(&runner).push();
    runner.close_now().await.er_test()?;
    assert_eq!(reply.await, Ok(Err(7)));
    parent.close_now().await.er_test()?;
    Ok(())
}

#[tokio::test]
async fn stop_before_first_poll() -> ErTest {
    let app = support::runner_app().await;
    let (run, ran) = tokio::sync::oneshot::channel();
    let sibling = AktorNew {
        name: "sibling".into(),
        kind: AktorKind::TokioTask {
            stuck: AktorStuck::Leave,
            runtime: tokio::runtime::Handle::current(),
        },
        start: AktorStart::Ready(async || ()),
        end: async move |()| assert!(ran.await.is_err()),
    };

    let runner = aktor_runner(
        &app,
        runner_setup(Duration::from_secs(5), async |runner| {
            runner.start(sibling, ()).await;
            aktor_task(
                runner,
                task("capture", AktorAtStop::CanBeCut),
                async move |_| run.send(()).unwrap(),
                |_| {},
            )
        }),
    )
    .await
    .er_test()?;

    runner.close_now().await.er_test()?;
    app.close_now().await.er_test()?;
    Ok(())
}

#[tokio::test]
async fn work_is_cut_at_grace() -> ErTest {
    let app = support::runner_app().await;
    let runner = empty_runner(&app, Duration::from_millis(100));
    let (entered, entered_wait) = tokio::sync::oneshot::channel();
    let capture = aktor_task(
        &runner,
        task("capture", AktorAtStop::MustFinish),
        async move |_| {
            entered.send(()).unwrap();
            core::future::pending::<()>().await
        },
        |went| went,
    );

    tokio::time::timeout(Duration::from_secs(1), entered_wait).await??;
    let report = tokio::time::timeout(Duration::from_secs(5), runner.close_now())
        .await?
        .unwrap_err()
        .1;
    assert!(matches!(capture.result().await, AktorWent::Crashed(_)));
    assert!(report.contains("capture"), "{report}");

    app.close_now().await.er_test()?;
    Ok(())
}

#[tokio::test]
async fn save_in_a_start_that_gets_closed() -> ErTest {
    let app = support::runner_app().await;
    let (saved, ran) = tokio::sync::oneshot::channel();

    let startup = aktor_runner(
        &app,
        runner_setup(Duration::from_secs(5), async |runner| {
            app.close_now();
            aktor_thread_async(
                runner,
                thread("save", AktorAtStop::MustFinish),
                async move |_| saved.send(()).unwrap(),
                |_| {},
            )
        }),
    );
    assert!(startup.await.is_err());

    ran.await?;
    app.close_now().await.er_test()?;
    Ok(())
}
