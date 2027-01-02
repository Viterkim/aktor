use super::*;
use er::*;

#[tokio::test]
async fn cancel_after_acquire() -> ErTest {
    let (_actor, main) = start(support::thread_definition((), 1)).await.unwrap();

    for runner in [false, true] {
        let (acquired, held) = tokio::sync::oneshot::channel();
        let (ending, ended) = tokio::sync::oneshot::channel();
        let (reported, closed) = tokio::sync::oneshot::channel();
        let database = AktorNew {
            name: "database".into(),
            kind: AktorKind::TokioThread,
            start: AktorStart::Ready(async || rusqlite::Connection::open_in_memory().unwrap()),
            end: move |db: rusqlite::Connection| {
                db.close().unwrap();
                ending.send(()).unwrap();
                Err(((), String::from("database close failed")))
            },
        };
        let waiting = AktorNew {
            name: "waiting".into(),
            kind: AktorKind::TokioTask {
                runtime: tokio::runtime::Handle::current(),
            },
            start: AktorStart::Ready(async move || {
                acquired.send(()).unwrap();
                core::future::pending::<()>().await
            }),
            end: (),
        };
        let on_close = Box::new(move |closed| reported.send(closed).unwrap());

        if runner {
            let room = aktor_runner(AktorRunnerSetup::InApp {
                app: &main,
                on_close: AktorOnClose::Tell(on_close),
            });
            aktor_start(&room, database).await.er_test()?;

            let mut starting = Box::pin(aktor_start(&room, waiting));
            tokio::select! {
                _ = &mut starting => panic!("the waiting start finished"),
                held = tokio::time::timeout(Duration::from_secs(3), held) => held??,
            }

            main.close_now();
            tokio::time::timeout(Duration::from_secs(3), ended).await??;
            drop(starting);
        } else {
            let app = aktor_app(AktorAppSetup {
                on_failure: Box::new(|(_, report)| eprintln!("{report}")),
                on_close,
                grace: AktorLimit::For(Duration::from_secs(1)),
                process: AktorProcess::KeepRunning,
            });
            aktor_start(&app, database).await.er_test()?;

            let mut starting = Box::pin(aktor_start(&app, waiting));
            tokio::select! {
                _ = &mut starting => panic!("the waiting start finished"),
                held = tokio::time::timeout(Duration::from_secs(3), held) => held??,
            }

            drop(starting);
            app.close_now();
            tokio::time::timeout(Duration::from_secs(3), ended).await??;
        }

        let closed = tokio::time::timeout(Duration::from_secs(3), closed).await??;
        let report = closed.unwrap_err().1;
        assert_eq!(
            report.matches("database close failed").count(),
            1,
            "{report}"
        );
    }

    tokio::time::timeout(Duration::from_secs(5), main.closed())
        .await?
        .er_test()?;
    Ok(())
}
