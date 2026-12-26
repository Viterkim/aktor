use super::*;
use er::*;

#[tokio::test]
async fn failed_start_skips_shutdown() -> ErTest {
    let (sent, received) = tokio::sync::oneshot::channel();
    let started = aktor_main(AktorMainSetup {
        start: async |app| {
            app.start(
                AktorNew {
                    name: "database".into(),
                    kind: AktorKind::TokioTask {
                        stuck: AktorStuck::Leave,
                        runtime: tokio::runtime::Handle::current(),
                    },
                    start: aktor::AktorStart::Try(async || {
                        Err::<(), _>(((), String::from("open refused")))
                    }),
                    end: (),
                },
                (),
            )
            .await
        },
        grace: Duration::from_secs(1),
        process: aktor::AktorProcess::KeepRunning,
        on_failure: Box::new(|(_, report)| eprintln!("{report}")),
        on_close: Box::new(move |_| sent.send(()).unwrap()),
    });
    assert!(started.await.is_err());
    assert!(received.await.is_err());
    Ok(())
}

#[tokio::test]
async fn cancel_after_acquire() -> ErTest {
    use futures_util::{FutureExt, future::Either};

    let main = start(support::thread_actor((), 1)).await;

    for runner in [false, true] {
        let (acquired, held) = tokio::sync::oneshot::channel();
        let (ending, ended) = tokio::sync::oneshot::channel();
        let (reported, closed) = tokio::sync::oneshot::channel();
        let database = AktorNew {
            name: "database".into(),
            kind: AktorKind::TokioThread {
                stuck: AktorStuck::Leave,
            },
            start: aktor::AktorStart::Ready(async || {
                rusqlite::Connection::open_in_memory().unwrap()
            }),
            end: move |db: rusqlite::Connection| {
                db.close().unwrap();
                ending.send(()).unwrap();
                Err(((), String::from("database close failed")))
            },
        };
        let waiting = AktorNew {
            name: "waiting".into(),
            kind: AktorKind::TokioTask {
                stuck: AktorStuck::Leave,
                runtime: tokio::runtime::Handle::current(),
            },
            start: aktor::AktorStart::Ready(async move || {
                acquired.send(()).unwrap();
                core::future::pending::<()>().await
            }),
            end: (),
        };
        let grace = Duration::from_secs(1);
        let shutdown = move |closed| reported.send(closed).unwrap();
        let mut starting = Box::pin(if runner {
            Either::Left(
                aktor::aktor_runner(
                    &main,
                    aktor::AktorRunnerSetup {
                        start: async |runner| {
                            runner.start(database, ()).await;
                            runner.start(waiting, ()).await;
                        },
                        grace: AktorGrace::Own(grace),
                        on_close: AktorOnClose::Tell(Box::new(shutdown)),
                    },
                )
                .map(drop),
            )
        } else {
            Either::Right(
                aktor_main(AktorMainSetup {
                    start: async |app| {
                        app.start(database, ()).await;
                        app.start(waiting, ()).await;
                    },
                    grace,
                    process: aktor::AktorProcess::KeepRunning,
                    on_failure: Box::new(|(_, report)| eprintln!("{report}")),
                    on_close: Box::new(shutdown),
                })
                .map(drop),
            )
        });

        tokio::select! {
            _ = &mut starting => panic!("the waiting start finished"),
            held = tokio::time::timeout(Duration::from_secs(3), held) => held??,
        }
        if runner {
            main.close_now();
            tokio::time::timeout(Duration::from_secs(3), ended).await??;
            drop(starting);
        } else {
            drop(starting);
            tokio::time::timeout(Duration::from_secs(3), ended).await??;
        }
        let closed = tokio::time::timeout(Duration::from_secs(3), closed).await??;
        let report = closed.unwrap_err().1;
        assert_eq!(
            report.to_string().matches("database close failed").count(),
            1,
            "{report}"
        );
    }

    tokio::time::timeout(Duration::from_secs(5), main.closed())
        .await?
        .er_test()?;
    Ok(())
}
