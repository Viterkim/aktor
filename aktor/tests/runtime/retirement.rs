use super::*;
use er::*;
use std::time::Duration;

#[tokio::test]
async fn crashed_database_waits_for_writer() -> ErTest {
    let (db_end, ended) = tokio::sync::oneshot::channel();
    let (writer_end, mut finished) = tokio::sync::oneshot::channel();
    let (writer_stop, stopped) = tokio::sync::oneshot::channel();
    let database = AktorNew {
        name: "database".into(),
        kind: AktorKind::TokioThread,
        start: AktorStart::Ready(async || ()),
        end: move |()| db_end.send(finished.try_recv()).unwrap(),
    };
    let writer = AktorNew {
        name: "writer".into(),
        kind: AktorKind::TokioThread,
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

#[tokio::test]
async fn end_saves_settings_after_log_timeout() -> ErTest {
    let (settings, saved) = tokio::sync::oneshot::channel();
    let database = AktorNew {
        name: "database".into(),
        kind: AktorKind::TokioThread,
        start: AktorStart::Ready(async || Vec::<String>::new()),
        end: (),
    };
    let ui = AktorNew {
        name: "ui".into(),
        kind: AktorKind::TokioThread,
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
