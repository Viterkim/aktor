use super::*;
use er::*;
use std::time::Duration;

#[cfg(feature = "testing")]
#[tokio::test]
async fn crashed_database_waits_for_writer() -> ErTest {
    let (db_end, ended) = tokio::sync::oneshot::channel();
    let (writer_end, mut finished) = tokio::sync::oneshot::channel();
    let (writer_stop, stopped) = tokio::sync::oneshot::channel();
    let database = AktorNew {
        name: "database".into(),
        kind: AktorKind::TokioThread(AktorStuck::Kill),
        start: AktorStart::Ready(async || ()),
        end: move |()| db_end.send(finished.try_recv()).unwrap(),
    };
    let writer = AktorNew {
        name: "writer".into(),
        kind: AktorKind::TokioThread(AktorStuck::Kill),
        start: AktorStart::Ready(async || ()),
        end: move |()| writer_end.send(()).unwrap(),
    };

    let actors = aktor_main(main_setup(Duration::from_secs(5), async |app| -> Boot<_> {
        let database = app.start(database, ()).await;
        let writer = app.start(writer, ()).await;

        Ok((database, writer))
    }))
    .await
    .er_test()?;
    let (release, held) = tokio::sync::oneshot::channel();

    let running = call(&actors.1, async move |_| {
        aktor_stopping().stopped().await;
        writer_stop.send(()).unwrap();
        held.await.unwrap();
    })
    .push();

    drop(call(&actors.0, async |_| panic!("database crashed")).push());
    stopped.await?;
    release.send(()).unwrap();
    running.await;
    actors.wait_until_closed().await;
    ended.await??;
    Ok(())
}

#[cfg(feature = "testing")]
#[tokio::test]
async fn end_saves_settings_after_log_timeout() -> ErTest {
    let (settings, saved) = tokio::sync::oneshot::channel();
    let database = AktorNew {
        name: "database".into(),
        kind: AktorKind::TokioThread(AktorStuck::Kill),
        start: AktorStart::Ready(async || Vec::<String>::new()),
        end: (),
    };
    let ui = AktorNew {
        name: "ui".into(),
        kind: AktorKind::TokioThread(AktorStuck::Kill),
        start: AktorStart::Ready(async |db: Aktor<Vec<String>>| db),
        end: async move |db: Aktor<Vec<String>>| {
            let save_log = call(&db, async |rows| rows.push("last entry".into()));
            let _ = tokio::time::timeout(Duration::from_millis(10), save_log).await;

            settings.send(()).unwrap();
        },
    };

    let app = aktor_main(main_setup(Duration::from_secs(5), async |app| -> Boot<_> {
        let database = app.start(database, ()).await;
        app.start(ui, &database).await;

        Ok(database)
    }))
    .await
    .er_test()?;

    drop(call(&app, async |_| panic!("database crashed")).push());
    app.wait_until_closed().await;
    saved.await?;
    Ok(())
}

#[tokio::test]
async fn left_threads() -> ErTest {
    struct Exited(std::sync::Arc<tokio::sync::Notify>);
    impl Drop for Exited {
        fn drop(&mut self) {
            self.0.notify_one();
        }
    }
    thread_local! {
        static EXIT: std::cell::Cell<Option<Exited>> = const { std::cell::Cell::new(None) };
    }

    #[cfg(feature = "std_thread")]
    let database_kind = AktorKind::StdThread;
    #[cfg(not(feature = "std_thread"))]
    let database_kind = AktorKind::TokioThread;

    let (checkpoint, db_end) = tokio::sync::oneshot::channel();
    let (release, writer) = std::sync::mpsc::channel();
    let finished = std::sync::Arc::new(tokio::sync::Notify::new());
    let ended = Exited(finished.clone());
    let (returned, observed) = tokio::sync::oneshot::channel();
    let grace = Duration::from_millis(100);
    let database = AktorNew {
        name: "database".into(),
        kind: database_kind(AktorStuck::Kill),
        start: AktorStart::Ready(async || ()),
        end: move |()| checkpoint.send(()).unwrap(),
    };
    let writer = AktorNew {
        name: "writer".into(),
        kind: AktorKind::TokioThread(AktorStuck::Leave),
        start: AktorStart::Ready(async move || EXIT.set(Some(ended))),
        end: move |()| {
            writer.recv().unwrap();
            Err::<(), _>(((), String::from("late writer failure")))
        },
    };

    let app = aktor_main(AktorMainSetup {
        start: async |app| -> Boot<_> {
            let database = app.start(database, ()).await;
            let writer = app.start(writer, ()).await;

            Ok((database, writer))
        },
        on_close: async move |report: AktorShutdownReport| {
            returned.send(report.to_string()).unwrap();
        },
        grace: aktor::AktorGrace {
            duration: grace,
            process: AktorProcess::KeepRunning,
        },
    })
    .await
    .er_test()?;

    let job = app
        .0
        .spawn(core::future::pending::<()>(), AktorJob::FinishBeforeEnd);
    let begin = std::time::Instant::now();
    let closed = app.wait_until_closed();
    let stopping = app.close_now();
    let callback = tokio::time::timeout(Duration::from_secs(2), observed)
        .await?
        .er_test()?;
    assert!(begin.elapsed() >= grace * 3);
    drop(app);
    assert!(matches!(
        futures_util::FutureExt::now_or_never(job),
        Some(Err((AktorJobError::Unfinished, _)))
    ));

    let stopped = tokio::time::timeout(Duration::from_secs(1), stopping)
        .await?
        .to_string();
    assert!(
        stopped.contains("Thread left running at shutdown for writer. Its outcome is unobserved"),
        "{stopped}"
    );
    assert!(
        stopped.contains("Shutdown did not start cleanup for database"),
        "{stopped}"
    );
    assert_eq!(callback, stopped);

    release.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(1), finished.notified()).await?;
    assert_eq!(closed.await.to_string(), stopped);
    assert!(
        tokio::time::timeout(Duration::from_secs(1), db_end)
            .await?
            .is_err()
    );
    Ok(())
}

#[cfg(feature = "testing")]
#[tokio::test]
async fn shutdown_receipt() -> ErTest {
    for force in [false, true] {
        let actor = AktorNew {
            name: "forced cleanup".into(),
            kind: AktorKind::TokioThread(AktorStuck::Kill),
            start: aktor::AktorStart::Ready(async || ()),
            end: async |_| Err::<(), _>(((), String::from("cleanup finished with an error"))),
        };

        let actors = aktor_main(main_setup(Duration::from_millis(300), async |app| {
            app.start(actor, ()).await
        }))
        .await
        .er_test()?;
        let actor = &actors;
        let (started, running) = tokio::sync::oneshot::channel();

        drop(
            super::closure::call(actor, async move |_| {
                started.send(()).unwrap();
                if force {
                    core::future::pending::<()>().await;
                } else {
                    panic!("operation failed before cleanup");
                }
            })
            .push(),
        );
        running.await.er_test()?;

        let report = actors.close_now().await;
        assert!(report.failed());
        if !force {
            let text = report.to_string();
            assert_eq!(text.matches("operation failed before cleanup").count(), 1);
            assert_eq!(text.matches("cleanup finished with an error").count(), 1);
        }
    }

    Ok(())
}
