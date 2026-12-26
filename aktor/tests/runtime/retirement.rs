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
        kind: AktorKind::TokioThread {
            stuck: AktorStuck::Cancel,
        },
        start: AktorStart::Ready(async || ()),
        end: move |()| db_end.send(finished.try_recv()).unwrap(),
    };
    let writer = AktorNew {
        name: "writer".into(),
        kind: AktorKind::TokioThread {
            stuck: AktorStuck::Cancel,
        },
        start: AktorStart::Ready(async || ()),
        end: move |()| writer_end.send(()).unwrap(),
    };

    let actors = aktor_main(main_setup(Duration::from_secs(5), async |app| {
        let database = app.start(database, ()).await;
        let writer = app.start(writer, ()).await;

        (database, writer)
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
    soon("the crash never told the writer to stop", stopped).await?;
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
        kind: AktorKind::TokioThread {
            stuck: AktorStuck::Cancel,
        },
        start: AktorStart::Ready(async || Vec::<String>::new()),
        end: (),
    };
    let ui = AktorNew {
        name: "ui".into(),
        kind: AktorKind::TokioThread {
            stuck: AktorStuck::Cancel,
        },
        start: AktorStart::Ready(async |db: Aktor<Vec<String>>| db),
        end: async move |db: Aktor<Vec<String>>| {
            let save_log = call(&db, async |rows| rows.push("last entry".into()));
            let _ = tokio::time::timeout(Duration::from_millis(10), save_log).await;

            settings.send(()).unwrap();
        },
    };

    let app = aktor_main(main_setup(Duration::from_secs(5), async |app| {
        let database = app.start(database, ()).await;
        app.start(ui, &database).await;

        database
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
    let (checkpoint, db_end) = tokio::sync::oneshot::channel();
    let (release, writer) = std::sync::mpsc::channel();
    let database = AktorNew {
        name: "database".into(),
        kind: AktorKind::TokioThread {
            stuck: AktorStuck::Cancel,
        },
        start: AktorStart::Ready(async || ()),
        end: move |()| checkpoint.send(()).unwrap(),
    };
    let writer = AktorNew {
        name: "writer".into(),
        kind: AktorKind::TokioThread {
            stuck: AktorStuck::Leave,
        },
        start: AktorStart::Ready(async || ()),
        end: move |()| writer.recv().unwrap(),
    };

    let app = aktor_main(main_setup(Duration::from_millis(100), async |app| {
        let database = app.start(database, ()).await;
        app.start(writer, ()).await;

        database
    }))
    .await
    .er_test()?;
    drop(app.spawn(core::future::pending::<()>(), AktorAtStop::MustFinish));

    let report = app.close_now().await.unwrap_err().1;
    assert!(
        report.contains("Thread left running at shutdown for writer"),
        "{report}"
    );
    db_end.await?;

    release.send(()).unwrap();
    Ok(())
}
