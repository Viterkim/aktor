#![cfg(all(feature = "tokio", feature = "local"))]

pub mod support;

use aktor::*;
use er::*;
use std::{cell::Cell, rc::Rc, time::Duration};
use support::test_app;

#[tokio::test]
async fn local_job_receipts() -> ErTest {
    // The rejected MustFinish job reports to another open app, even one in a parallel test.
    if std::env::var_os("AKTOR_TEST_CASE").is_none() {
        support::run_test("local_job_receipts", "own process");

        return Ok(());
    }

    let executor = tokio::task::LocalSet::new();
    executor
        .run_until(async {
            let (sent, received) = tokio::sync::oneshot::channel();
            let actor = AktorNew {
                name: "jobs".into(),
                kind: AktorKind::TokioLocal {
                    executor: &executor,
                },
                start: AktorStart::Ready(async move || {
                    aktor_spawn(
                        async move { sent.send(()).expect("job receiver is alive") },
                        AktorAtStop::MustFinish,
                        AktorIfItEnds::OwnerGoesOn,
                    );
                }),
                end: (),
            };
            let app = test_app(Duration::from_secs(5));
            let jobs = aktor_start(&app, actor).await.er_test()?;

            let first = jobs.spawn(async {}, AktorAtStop::MustFinish);

            app.close_now().await.er_test()?;
            let failure = er_assert_err!(jobs.spawn(async {}, AktorAtStop::MustFinish).await);
            assert_eq!(failure.0, AktorWentError::NeverRan);

            first.await.er_test()?;
            received.await?;
            ErTest::Ok(())
        })
        .await
}

#[tokio::test]
async fn unread_local_failures() -> ErTest {
    let executor = tokio::task::LocalSet::new();
    executor
        .run_until(async {
            let (tell, mut heard) = tokio::sync::mpsc::unbounded_channel();
            let actor = AktorNew {
                name: "jobs".into(),
                kind: AktorKind::TokioLocal {
                    executor: &executor,
                },
                start: AktorStart::Ready(async || {}),
                end: (),
            };
            let app = aktor_app(AktorAppSetup {
                on_failure: Box::new(move |(_, report)| tell.send(report).unwrap()),
                on_close: Box::new(|_| {}),
                grace: AktorLimit::For(Duration::from_secs(5)),
                process: AktorProcess::KeepRunning,
            });
            let jobs = aktor_start(&app, actor).await.er_test()?;

            let full = || async { Err::<(), _>((85, String::from("disk full"))) };

            let read = jobs.spawn(full(), AktorAtStop::MustFinish).await;
            assert!(matches!(read, Err((AktorWentError::Failed(85), _))));

            drop(jobs.spawn(full(), AktorAtStop::MustFinish));
            drop(jobs.spawn(async { panic!("no ink") }, AktorAtStop::CanBeCut));
            for text in ["disk full", "no ink"] {
                let report = heard.recv().await.er_test()?;
                assert!(report.contains(text), "{report}");
            }

            app.close_now().await.er_test()?;
            ErTest::Ok(())
        })
        .await
}

#[tokio::test]
async fn cancelled_job_drops_before_end() -> ErTest {
    struct Dropped(Rc<Cell<bool>>);
    impl Drop for Dropped {
        fn drop(&mut self) {
            self.0.set(true);
        }
    }

    tokio::task::LocalSet::new()
        .run_until(async {
            let dropped = Rc::new(Cell::new(false));
            let seen = dropped.clone();
            let (send, dropped_at_end) = tokio::sync::oneshot::channel();
            let actor = AktorNew {
                name: "local".into(),
                kind: AktorKind::Local,
                start: AktorStart::Ready(async || ()),
                end: move |()| send.send(seen.get()).unwrap(),
            };
            let app = aktor_local_app(AktorLocalAppSetup {
                failure_ids: core::num::NonZeroU128::MIN,
                on_failure: |(_, report)| std::eprintln!("{report}"),
                clock: local::clock::Tokio,
                spawn: |future| {
                    tokio::task::spawn_local(future);
                },
                start: async |app| app.start(actor, ()).await,
                on_close: |_| {},
                grace: AktorLimit::For(Duration::from_secs(5)),
            })
            .await
            .er_test()?;

            let (entered, running) = tokio::sync::oneshot::channel();
            app.spawn(
                async move {
                    let _dropped = Dropped(dropped);
                    entered.send(()).unwrap();
                    core::future::pending::<()>().await;
                },
                AktorAtStop::CanBeCut,
            );
            running.await?;

            app.close_now().await.er_test()?;
            assert!(dropped_at_end.await?);
            ErTest::Ok(())
        })
        .await
}

#[tokio::test]
async fn dropped_local_set_reports_drop_panic() -> ErTest {
    struct Broken;
    impl Drop for Broken {
        fn drop(&mut self) {
            panic!("application destructor failed");
        }
    }

    let executor = tokio::task::LocalSet::new();
    let database = AktorNew {
        name: "database".into(),
        kind: AktorKind::TokioLocal {
            executor: &executor,
        },
        start: AktorStart::Ready(async || Broken),
        end: (),
    };
    let app = test_app(Duration::from_secs(5));
    let _database = executor
        .run_until(aktor_start(&app, database))
        .await
        .er_test()?;

    drop(executor);
    let report = app.closed().await.unwrap_err().1;

    assert!(report.contains("application destructor failed"), "{report}");
    Ok(())
}
