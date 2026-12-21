use super::*;
use er::*;
use std::rc::Rc;

#[derive(Er)]
pub struct DeviceLost;

async fn lose_device() -> ErResult<(), DeviceLost> {
    er_bail!(())
}

#[tokio::test]
async fn stop() -> ErTest {
    let parent = crate::support::runner_app().await;
    let actor = AktorWorkNew {
        name: "capture".into(),
        kind: AktorKind::TokioThread(aktor::AktorStuck::Leave),
        work: async move || {
            let _local = Rc::new(42_u32);
            core::future::pending::<()>().await
        },
        job: AktorJob::DropAtStop,
    };

    let capture = aktor_runner(
        &parent,
        runner_setup(Duration::from_secs(5), async |runner| {
            runner.start(actor, ()).await
        }),
    )
    .await
    .er_test()?;

    let closed: aktor::AktorClosed = capture.close_now();
    tokio::spawn(closed)
        .await
        .er_test()?
        .into_result()
        .er_test()?;

    er_assert_err!(capture.result().await, AktorRunnerError::Ended);

    parent.close_now().await.into_result().er_test()?;
    Ok(())
}

#[tokio::test]
async fn keeps_error_type() -> ErTest {
    let parent = crate::support::runner_app().await;
    let actor = AktorWorkNew {
        name: "encoder".into(),
        kind: AktorKind::TokioThread(aktor::AktorStuck::Leave),
        work: lose_device,
        job: AktorJob::DropAtStop,
    };

    let encoder = aktor_runner(
        &parent,
        runner_setup(Duration::from_secs(5), async |runner| {
            runner.start(actor, ()).await
        }),
    )
    .await
    .er_test()?;

    let (error, report) = er_assert_err!(encoder.result().await);
    assert!(matches!(error, AktorRunnerError::Application(DeviceLost)));
    assert!(report.contains("DeviceLost"));

    parent.close_now().await.into_result().er_test()?;
    Ok(())
}

#[tokio::test]
async fn early_work_error() -> ErTest {
    let app = support::runner_app().await;
    let (sent, failed) = tokio::sync::oneshot::channel();
    let encoder = AktorWorkNew {
        name: "encoder".into(),
        kind: AktorKind::TokioTask {
            stuck: AktorStuck::Leave,
            runtime: tokio::runtime::Handle::current(),
        },
        work: async move || {
            sent.send(()).unwrap();
            lose_device().await
        },
        job: AktorJob::DropAtStop,
    };

    let runner = aktor_runner(
        &app,
        runner_setup(Duration::from_secs(5), async |runner| -> Boot<_> {
            let encoder = runner.start(encoder, ()).await;
            failed.await.unwrap();

            Ok(encoder)
        }),
    )
    .await
    .er_test()?;

    er_assert_err!(
        runner.result().await,
        AktorRunnerError::Application(DeviceLost)
    );
    app.close_now().await.into_result().er_test()
}

#[tokio::test]
#[should_panic(expected = "already taken")]
async fn result_twice() {
    let parent = crate::support::runner_app().await;
    let actor = AktorWorkNew {
        name: "capture".into(),
        kind: AktorKind::TokioThread(aktor::AktorStuck::Leave),
        work: async || (),
        job: AktorJob::DropAtStop,
    };

    let runner = aktor_runner(
        &parent,
        runner_setup(Duration::from_secs(5), async |runner| {
            runner.start(actor, ()).await
        }),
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
    let actor = AktorWorkNew {
        name: "capture".into(),
        kind: AktorKind::TokioThread(AktorStuck::Leave),
        work: async move || {
            entered.send(()).unwrap();
            aktor_stopping().stopped().await;
            ErOk::<_, DeviceLost>(42_u32)
        },
        job: AktorJob::FinishBeforeEnd,
    };

    let runner = aktor_runner(
        &app,
        runner_setup(Duration::from_secs(5), async |runner| {
            runner.start(actor, ()).await
        }),
    )
    .await
    .er_test()?;

    tokio::time::timeout(Duration::from_secs(5), entered_wait).await??;
    drop(runner.result());
    let done: AktorRunnerResult<_, DeviceLost> = runner.result();
    let waiter = tokio::spawn(done);
    drop(runner);

    let result = tokio::time::timeout(Duration::from_secs(5), waiter).await??;
    assert_eq!(result.er_test()?, 42);

    app.close_now().await.into_result().er_test()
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
    };
    let flush = AktorNew {
        name: "flush".into(),
        kind: AktorKind::TokioThread(aktor::AktorStuck::Leave),
        start: AktorStart::Ready(async || ()),
        end: move |()| {
            entered.send(()).unwrap();
            held.recv().unwrap();
        },
    };
    let parent = crate::support::runner_app().await;
    let runner = aktor_runner(
        &parent,
        runner_setup(Duration::from_secs(5), async |runner| -> Boot<_> {
            let cache = runner.start(cache, ()).await;
            let flush = runner.start(flush, ()).await;

            Ok((cache, flush))
        }),
    )
    .await
    .er_test()?;

    let receipt = runner.0.spawn(
        async { ErOk::<_, DeviceLost>(7_u32) },
        AktorJob::FinishBeforeEnd,
    );
    assert_eq!(receipt.await.er_test()?, 7);

    let closing = runner.close_now();
    ending.await.er_test()?;

    let receipt = runner.0.spawn(async {}, AktorJob::FinishBeforeEnd);
    assert!(matches!(receipt.await, Err((AktorJobError::Unfinished, _))));

    release.send(()).er_test()?;
    closing.await.into_result().er_test()?;
    parent.close_now().await.into_result().er_test()?;
    Ok(())
}

#[tokio::test]
async fn sibling_errors() -> ErTest {
    let (release, released) = tokio::sync::oneshot::channel();
    let first = AktorWorkNew {
        name: "encoder".into(),
        kind: AktorKind::TokioThread(aktor::AktorStuck::Leave),
        work: async move || {
            released.await.unwrap();
            lose_device().await
        },
        job: AktorJob::DropAtStop,
    };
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
        runner_setup(Duration::from_secs(5), async |runner| -> Boot<_> {
            let first = runner.start(first, ()).await;
            runner.start(second, ()).await;

            Ok(first)
        }),
    )
    .await
    .er_test()?;
    release.send(()).er_test()?;

    let (error, report) = er_assert_err!(app.result().await);
    assert!(matches!(error, AktorRunnerError::Application(DeviceLost)));
    assert!(report.contains("DeviceLost") && report.contains("device lost"));

    parent.close_now().await.into_result().er_test()?;
    Ok(())
}

#[tokio::test]
async fn panics() -> ErTest {
    let (closed, finished) = tokio::sync::oneshot::channel();
    let parent = crate::support::runner_app().await;
    let actor = AktorWorkNew {
        name: "decoder".into(),
        kind: AktorKind::TokioTask {
            stuck: aktor::AktorStuck::Leave,
            runtime: tokio::runtime::Handle::current(),
        },
        work: async move || {
            fn explode() {
                panic!("decoder exploded")
            }
            explode()
        },
        job: AktorJob::DropAtStop,
    };

    let decoder = aktor_runner(
        &parent,
        AktorRunnerSetup {
            start: async |runner| runner.start(actor, ()).await,
            on_close: move |report| closed.send(report).unwrap(),
            grace: Duration::from_secs(5),
        },
    )
    .await
    .er_test()?;
    er_assert_err!(decoder.result().await, AktorRunnerError::Ended);
    assert!(
        finished
            .await
            .er_test()?
            .to_string()
            .contains("decoder exploded")
    );

    parent.close_now().await.into_result().er_test()?;
    Ok(())
}

#[tokio::test]
async fn drop_stops_runner() -> ErTest {
    let (done, ended) = tokio::sync::oneshot::channel();
    let parent = crate::support::runner_app().await;
    let actor = AktorNew {
        name: "transient".into(),
        #[cfg(feature = "std_thread")]
        kind: AktorKind::StdThread(aktor::AktorStuck::Leave),
        #[cfg(not(feature = "std_thread"))]
        kind: AktorKind::TokioThread(aktor::AktorStuck::Leave),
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
    parent.close_now().await.into_result().er_test()?;
    Ok(())
}

#[tokio::test]
async fn runner_member_policy() -> ErTest {
    let parent = crate::support::runner_app().await;
    for stuck in [AktorStuck::Kill, AktorStuck::Leave] {
        let (mut release, held) = tokio::sync::oneshot::channel::<()>();
        let (saved, database_end) = tokio::sync::oneshot::channel();
        let database = AktorNew {
            name: "database".into(),
            kind: AktorKind::TokioTask {
                stuck: AktorStuck::Kill,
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
            end: async move |()| held.await.unwrap(),
        };

        let runner = aktor_runner(
            &parent,
            runner_setup(Duration::from_millis(200), async |runner| -> Boot<_> {
                let database = runner.start(database, ()).await;
                let flush = runner.start(flush, ()).await;

                Ok((database, flush))
            }),
        )
        .await
        .er_test()?;

        let report = runner.close_now().await;
        assert!(report.failed(), "{report}");
        tokio::time::timeout(Duration::from_secs(5), release.closed()).await?;
        let saved = tokio::time::timeout(Duration::from_secs(5), database_end).await?;
        assert_eq!(saved.is_ok(), stuck == AktorStuck::Kill, "{report}");
    }

    parent.close_now().await.into_result().er_test()?;
    Ok(())
}

#[tokio::test]
async fn reports_late_flush() -> ErTest {
    let parent = crate::support::runner_app().await;
    let (sent, report) = tokio::sync::oneshot::channel();
    let actor = AktorWorkNew {
        name: "gpu".into(),
        kind: AktorKind::TokioThread(aktor::AktorStuck::Leave),
        work: async || core::future::pending::<()>().await,
        job: AktorJob::DropAtStop,
    }
    .end(async || {
        tokio::task::yield_now().await;
        Err::<(), _>(((), String::from("late flush failed")))
    });

    let gpu = aktor_runner(
        &parent,
        AktorRunnerSetup {
            start: async |runner| runner.start(actor, ()).await,
            on_close: move |report| sent.send(report).unwrap(),
            grace: Duration::from_secs(1),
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
    parent.close_now().await.into_result().er_test()?;
    Ok(())
}

#[tokio::test]
async fn leave_after_blocking_call() -> ErTest {
    let grace = Duration::from_millis(20);
    let (release, released) = std::sync::mpsc::channel();
    let (entered, blocking) = tokio::sync::oneshot::channel();

    let device = AktorWorkNew {
        name: "gpu".into(),
        kind: AktorKind::TokioThread(aktor::AktorStuck::Leave),
        work: async move || {
            entered.send(()).unwrap();

            released.recv().unwrap();

            // The owner thread can open the cleanup gate only after this poll yields.
            let (release, released) = tokio::sync::oneshot::channel();
            tokio::spawn(async move { release.send(()).unwrap() });
            released.await.unwrap()
        },
        job: AktorJob::DropAtStop,
    };
    let parent = crate::support::runner_app().await;
    let gpu = aktor_runner(
        &parent,
        runner_setup(grace, async |runner| runner.start(device, ()).await),
    )
    .await
    .er_test()?;
    blocking.await.er_test()?;
    let stopping = gpu.close_now();
    let report = tokio::time::timeout(Duration::from_secs(2), gpu.wait_until_closed()).await?;
    assert!(
        report
            .to_string()
            .contains("Thread left running at shutdown for gpu")
    );
    let closing = parent.close_now();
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
    let actor = AktorWorkNew {
        name: "gpu".into(),
        kind: AktorKind::TokioThread(aktor::AktorStuck::Leave),
        work: async move || {
            entered.send(()).unwrap();
            held.recv().unwrap();
            ErOk::<_, DeviceLost>(7_u32)
        },
        job: AktorJob::DropAtStop,
    }
    .end(move || drop(owner));

    let gpu = aktor_runner(
        &parent,
        runner_setup(Duration::from_millis(20), async |runner| {
            runner.start(actor, ()).await
        }),
    )
    .await
    .er_test()?;

    blocking.await.er_test()?;
    gpu.close_now().await;

    release.send(()).er_test()?;
    assert!(
        tokio::time::timeout(Duration::from_secs(2), owner_gone)
            .await?
            .is_err()
    );
    er_assert_err!(gpu.result().await, AktorRunnerError::Ended);

    parent.close_now().await.into_result().er_test()?;
    Ok(())
}

#[tokio::test]
async fn finite_task_stops_sibling() -> ErTest {
    let (finish, finished) = tokio::sync::oneshot::channel();
    let (end, ended) = tokio::sync::oneshot::channel();
    let (release, held) = tokio::sync::oneshot::channel();
    let task = AktorWorkNew {
        name: "task".into(),
        kind: AktorKind::TokioTask {
            stuck: aktor::AktorStuck::Leave,
            runtime: tokio::runtime::Handle::current(),
        },
        work: async move || {
            finished.await.unwrap();
            ErOk::<_, DeviceLost>(7_u32)
        },
        job: AktorJob::DropAtStop,
    };
    let sibling = AktorNew {
        name: "sibling".into(),
        #[cfg(feature = "std_thread")]
        kind: AktorKind::StdThread(aktor::AktorStuck::Leave),
        #[cfg(not(feature = "std_thread"))]
        kind: AktorKind::TokioThread(aktor::AktorStuck::Leave),
        start: AktorStart::Ready(async || ()),
        end: async move |()| {
            end.send(()).unwrap();
            held.await.unwrap();
        },
    };

    let parent = crate::support::runner_app().await;
    let runner = aktor_runner(
        &parent,
        runner_setup(Duration::from_secs(5), async |runner| -> Boot<_> {
            let task = runner.start(task, ()).await;
            runner.start(sibling, ()).await;

            Ok(task)
        }),
    )
    .await
    .er_test()?;
    finish.send(()).er_test()?;

    tokio::time::timeout(Duration::from_secs(5), ended).await??;
    let mut result = runner.result();
    assert!(support::poll(&mut result).is_pending());

    release.send(()).er_test()?;
    assert_eq!(result.await.er_test()?, 7);
    parent.close_now().await.into_result().er_test()?;
    Ok(())
}

#[cfg(feature = "testing")]
#[tokio::test]
async fn app_closes_runners_before_database() -> ErTest {
    let (saved, rows) = tokio::sync::oneshot::channel();
    let (closed, runner_report) = tokio::sync::oneshot::channel();
    let actor = AktorNew {
        name: "database".into(),
        kind: AktorKind::TokioThread(AktorStuck::Leave),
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
                Err::<(), _>(((), String::from("writer close sentinel")))
            },
        };

        aktor_runner(
            &host,
            AktorRunnerSetup {
                start: async |runner| runner.start(actor, ()).await,
                on_close: move |report| closed.send(report).unwrap(),
                grace: Duration::from_secs(10),
            },
        )
        .await
    })
    .await
    .er_test()?;

    let report = app.close_now().await;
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
    app.close_now().await.into_result().er_test()?;
    let entered = std::sync::atomic::AtomicBool::new(false);
    let entered = std::sync::Arc::new(entered);
    let init = entered.clone();
    let actor = AktorNew {
        name: "too late".into(),
        kind: AktorKind::TokioThread(aktor::AktorStuck::Leave),
        start: AktorStart::Ready(async move || {
            init.store(true, std::sync::atomic::Ordering::SeqCst)
        }),
        end: |()| {},
    };

    let rejected = aktor_runner(
        &app,
        runner_setup(Duration::from_secs(1), async |runner| {
            runner.start(actor, ()).await
        }),
    )
    .await;
    assert!(matches!(rejected, Err((AktorStartError::Failed, _))));
    assert!(!entered.load(std::sync::atomic::Ordering::SeqCst));
    Ok(())
}

#[tokio::test]
async fn stuck_runner_leaves_database_time() -> ErTest {
    let (done, ended) = tokio::sync::oneshot::channel();
    let actor = AktorNew {
        name: "database".into(),
        kind: AktorKind::TokioThread(AktorStuck::Leave),
        start: AktorStart::Ready(async || ()),
        end: move |()| done.send(()).unwrap(),
    };

    let app = aktor_main(main_setup(Duration::from_millis(80), async |app| {
        app.start(actor, ()).await
    }))
    .await
    .er_test()?;

    let (release, held) = std::sync::mpsc::channel();
    let actor = AktorNew {
        name: "writer".into(),
        kind: AktorKind::TokioThread(AktorStuck::Leave),
        start: AktorStart::Ready(async || ()),
        end: move |()| held.recv().unwrap(),
    };

    let writer = aktor_runner(
        &app,
        runner_setup(Duration::from_millis(90), async |runner| {
            runner.start(actor, ()).await
        }),
    )
    .await
    .er_test()?;

    let report = tokio::time::timeout(Duration::from_secs(2), app.close_now()).await?;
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

#[tokio::test]
async fn both_stuck_in_main_report() -> ErTest {
    let app = crate::support::runner_app().await;
    let (release_first, first) = std::sync::mpsc::channel::<()>();
    let (release_second, second) = std::sync::mpsc::channel::<()>();
    let actor = |name: &str| AktorNew {
        name: name.into(),
        kind: AktorKind::TokioThread(AktorStuck::Kill),
        start: AktorStart::Ready(async || ()),
        end: (),
    };

    let runner = aktor_runner(
        &app,
        runner_setup(Duration::from_millis(100), async |runner| -> Boot<_> {
            let first = runner.start(actor("first"), ()).await;
            let second = runner.start(actor("second"), ()).await;

            Ok((first, second))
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
    let first = runner.0.spawn(block(first), AktorJob::FinishBeforeEnd);
    let second = runner.1.spawn(block(second), AktorJob::FinishBeforeEnd);

    // On a busy machine the close can be over before a thread gets to its work.
    for _ in 0..2 {
        running.recv().await.er_test()?;
    }

    let report = app.close_now().await.to_string();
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
        kind: AktorKind::TokioThread(aktor::AktorStuck::Leave),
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
    runner.close_now().await.into_result().er_test()?;
    assert_eq!(reply.await, Ok(Err(7)));
    parent.close_now().await.into_result().er_test()?;
    Ok(())
}

#[tokio::test]
async fn stop_before_first_poll() -> ErTest {
    let app = support::runner_app().await;
    let (run, ran) = tokio::sync::oneshot::channel();
    let kind = || AktorKind::TokioTask {
        stuck: AktorStuck::Leave,
        runtime: tokio::runtime::Handle::current(),
    };
    let capture = AktorWorkNew {
        name: "capture".into(),
        kind: kind(),
        work: async move || run.send(()).unwrap(),
        job: AktorJob::DropAtStop,
    };
    let sibling = AktorNew {
        name: "sibling".into(),
        kind: kind(),
        start: AktorStart::Ready(async || ()),
        end: async move |()| assert!(ran.await.is_err()),
    };

    let runner = aktor_runner(
        &app,
        runner_setup(Duration::from_secs(5), async |runner| {
            let capture = runner.start(capture, ());
            runner.start(sibling, ()).await;

            capture.await
        }),
    )
    .await
    .er_test()?;

    runner.close_now().await.into_result().er_test()?;
    app.close_now().await.into_result().er_test()
}

#[tokio::test]
async fn work_finishes_after_stop() -> ErTest {
    let app = support::runner_app().await;
    let actor = AktorWorkNew {
        name: "capture".into(),
        kind: AktorKind::TokioTask {
            stuck: AktorStuck::Leave,
            runtime: tokio::runtime::Handle::current(),
        },
        work: async || {
            aktor_stopping().stopped().await;
            ErOk::<_, DeviceLost>(42_u32)
        },
        job: AktorJob::FinishBeforeEnd,
    };

    let runner = aktor_runner(
        &app,
        runner_setup(Duration::from_secs(1), async |runner| {
            runner.start(actor, ()).await
        }),
    )
    .await
    .er_test()?;

    runner.close_now();
    assert_eq!(runner.result().await.er_test()?, 42);

    app.close_now().await.into_result().er_test()
}

#[tokio::test]
async fn work_is_cut_at_grace() -> ErTest {
    let app = support::runner_app().await;
    let (entered, entered_wait) = tokio::sync::oneshot::channel();
    let (alive, dropped) = tokio::sync::oneshot::channel::<()>();
    let capture = AktorWorkNew {
        name: "capture".into(),
        kind: AktorKind::TokioTask {
            stuck: AktorStuck::Leave,
            runtime: tokio::runtime::Handle::current(),
        },
        work: async move || {
            entered.send(()).unwrap();
            core::future::pending::<()>().await;
            drop(alive);
        },
        job: AktorJob::FinishBeforeEnd,
    };

    let runner = aktor_runner(
        &app,
        runner_setup(Duration::from_millis(100), async |runner| -> Boot<_> {
            let capture = runner.start(capture, ()).await;
            runner.start(support::thread_actor((), 1), ()).await;

            Ok(capture)
        }),
    )
    .await
    .er_test()?;

    tokio::time::timeout(Duration::from_secs(1), entered_wait).await??;
    let report = tokio::time::timeout(Duration::from_secs(5), runner.close_now())
        .await?
        .to_string();
    er_assert_err!(runner.result().await, AktorRunnerError::Ended);
    // A cut job's future drops when its task next runs, which can be after the report is out.
    assert!(
        tokio::time::timeout(Duration::from_secs(5), dropped)
            .await?
            .is_err()
    );
    assert!(
        report.contains("JobCut") && report.contains("loop_actor.rs"),
        "{report}"
    );

    app.close_now().await.into_result().er_test()
}

#[tokio::test]
async fn stop_before_work_commits() -> ErTest {
    for waits in [false, true] {
        let app = support::runner_app().await;
        let (closed, ended) = tokio::sync::oneshot::channel();
        let (run, mut ran) = tokio::sync::oneshot::channel::<()>();

        let capture = AktorWorkNew {
            name: "capture".into(),
            kind: AktorKind::TokioThread(AktorStuck::Leave),
            work: move || {
                run.send(()).unwrap();
                core::future::pending::<()>()
            },
            job: AktorJob::FinishBeforeEnd,
        }
        .end(move || closed.send(()).unwrap());

        let startup = aktor_runner(
            &app,
            runner_setup(Duration::from_millis(100), async |runner| -> Boot<_> {
                let capture = runner.start(capture, ()).await;
                app.close_now();
                if waits {
                    core::future::pending::<()>().await;
                }

                Ok(capture)
            }),
        );

        let Err((_, report)) = startup.await else {
            panic!("work committed after the parent had stopped");
        };
        tokio::time::timeout(Duration::from_secs(1), ended).await??;
        assert!(!report.contains("JobCut"), "{report}");
        assert_eq!(
            ran.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Closed)
        );

        app.close_now().await.into_result().er_test()?;
    }

    Ok(())
}
