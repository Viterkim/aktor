use super::*;
use er::*;
use std::time::Duration;

#[cfg(feature = "testing")]
async fn start<Path, Setup>(setup: Setup, grace: Duration) -> AktorStarted<Setup::Handles>
where
    Setup: AktorActors<Path, Group = AktorGroup>,
    Setup::Error: std::fmt::Debug,
{
    let started = aktor_start(AktorSetup {
        actors: setup,
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: grace,
            stuck: aktor::AktorGroupStuck::KeepRunning,
        },
    });

    let (app, _) = started.await.unwrap();
    app
}

#[cfg(feature = "testing")]
#[tokio::test]
async fn crashed_database_waits_for_writer() -> ErTest {
    let (db_end, mut ended) = tokio::sync::oneshot::channel();
    let (writer_stop, stopped) = tokio::sync::oneshot::channel();
    let database = AktorNew {
        name: "database".into(),
        kind: AktorKind::TokioThread(AktorStuck::Kill),
        start: AktorStart::Ready(async || ()),
        end: move |()| db_end.send(()).unwrap(),
        hooks: AktorHooks::NONE,
        capacity: 1,
    };
    let actors = start(
        (database, support::thread_actor((), 1)),
        Duration::from_secs(2),
    )
    .await;
    let (release, held) = tokio::sync::oneshot::channel();

    let running = call(&actors.1, async move |_| {
        aktor_stopping().stopped().await;
        writer_stop.send(()).unwrap();
        held.await.unwrap();
    })
    .send()
    .await;

    call(&actors.0, async |_| panic!("database crashed"))
        .cast()
        .await;
    stopped.await?;
    assert!(
        tokio::time::timeout(Duration::from_millis(40), &mut ended)
            .await
            .is_err()
    );

    release.send(()).unwrap();
    running.await;
    actors.wait_until_closed().await;
    ended.await?;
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
    let (app, _) = aktor_start(AktorSetup {
        actors: (
            AktorNew {
                name: "database".into(),
                kind: database_kind(AktorStuck::Kill),
                start: AktorStart::Ready(async || ()),
                end: move |()| checkpoint.send(()).unwrap(),
                hooks: AktorHooks::NONE,
                capacity: 1,
            },
            AktorNew {
                name: "writer".into(),
                kind: AktorKind::TokioThread(AktorStuck::Leave),
                start: AktorStart::Ready(async move || EXIT.set(Some(ended))),
                end: move |()| {
                    writer.recv().unwrap();
                    Err::<(), _>(((), String::from("late writer failure")))
                },
                hooks: AktorHooks::NONE,
                capacity: 1,
            },
        ),
        grace: aktor::AktorGrace {
            duration: grace,
            stuck: AktorGroupStuck::KeepRunning,
        },
        on_close: async move |report: AktorShutdownReport| {
            returned.send(report.to_string()).unwrap();
        },
    })
    .await
    .er_test()?;

    let job = app
        .0
        .spawn(core::future::pending::<()>(), AktorJob::FinishBeforeEnd);
    let begin = std::time::Instant::now();
    let closed = app.wait_until_closed();
    app.close_now();
    let stopping = app.wait_until_closed();
    let callback = tokio::time::timeout(Duration::from_secs(2), observed)
        .await?
        .er_test()?;
    assert!(begin.elapsed() >= grace * 3);
    drop(app);
    assert!(matches!(
        futures_util::FutureExt::now_or_never(job),
        Some(Err((AktorJobError::Dropped, _)))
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
        let actors = start(
            AktorNew {
                name: "forced cleanup".into(),
                kind: AktorKind::TokioThread(AktorStuck::Kill),
                start: aktor::AktorStart::Ready(async || ()),
                end: async |_| Err::<(), _>(((), String::from("cleanup finished with an error"))),
                hooks: AktorHooks::NONE,
                capacity: 32,
            },
            Duration::from_millis(300),
        )
        .await;
        let actor = &actors;
        let (started, running) = tokio::sync::oneshot::channel();

        super::closure::call(actor, async move |_| {
            started.send(()).unwrap();
            if force {
                core::future::pending::<()>().await;
            } else {
                panic!("operation failed before cleanup");
            }
        })
        .cast()
        .await;
        running.await.er_test()?;

        actors.close_now();
        let report = actors.wait_until_closed().await;
        assert!(report.failed());
        if !force {
            let text = report.to_string();
            assert_eq!(text.matches("operation failed before cleanup").count(), 1);
            assert_eq!(text.matches("cleanup finished with an error").count(), 1);
        }
    }

    Ok(())
}

#[cfg(feature = "testing")]
#[tokio::test]
async fn retire_with_reply() -> ErTest {
    for draining in [false, true] {
        let actors = start(
            AktorNew {
                name: "last reply".into(),
                kind: AktorKind::TokioThread(AktorStuck::Kill),
                start: aktor::AktorStart::Ready(async || ()),
                end: (),
                hooks: AktorHooks::NONE,
                capacity: 3,
            },
            Duration::from_secs(5),
        )
        .await;
        let actor = &actors;
        let (release, held) = tokio::sync::oneshot::channel();

        super::closure::call(actor, async move |_| held.await.unwrap())
            .cast()
            .await;
        let last = super::closure::call(actor, async move |_| {
            aktor::aktor_retire();
            Err::<(), u8>(85)
        })
        .send()
        .await;
        let queued = super::closure::call(actor, async |_| ()).send().await;

        if draining {
            actors.close_now();
        }
        release.send(()).er_test()?;

        assert_eq!(last.await, Err(85));
        assert!(futures_util::FutureExt::now_or_never(queued).is_none());
        assert!(
            futures_util::FutureExt::now_or_never(
                super::closure::call(actor, async |_| ())
                    .send()
                    .into_future()
            )
            .is_none()
        );
        actors.wait_until_closed().await.into_result().er_test()?;
    }

    Ok(())
}
