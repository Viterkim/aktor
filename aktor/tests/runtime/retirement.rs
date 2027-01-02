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

    let app = support::test_app(Duration::from_secs(5));
    let database = aktor_start(&app, database).await.er_test()?;
    let writer = aktor_start(&app, writer).await.er_test()?;
    let (release, held) = tokio::sync::oneshot::channel();

    let running = call(&writer, async move |_| {
        aktor_stopping().stopped().await;
        writer_stop.send(()).unwrap();
        held.await.unwrap();
    })
    .push();

    drop(call(&database, async |_| panic!("database crashed")).push());
    soon("writer received no stop after database crash", stopped).await?;
    release.send(()).unwrap();
    running.await;
    app.wait_until_closed().await;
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
    let app = support::test_app(Duration::from_secs(5));
    let database = aktor_start(&app, database).await.er_test()?;

    let db = database.clone();
    let ui = AktorNew {
        name: "ui".into(),
        kind: AktorKind::TokioThread,
        start: AktorStart::Ready(async || db),
        end: async move |db: Aktor<Vec<String>>| {
            let save_log = call(&db, async |rows| rows.push("last entry".into()));
            let _ = tokio::time::timeout(Duration::from_millis(10), save_log).await;

            settings.send(()).unwrap();
        },
    };
    aktor_start(&app, ui).await.er_test()?;

    drop(call(&database, async |_| panic!("database crashed")).push());
    app.wait_until_closed().await;
    saved.await?;
    Ok(())
}
