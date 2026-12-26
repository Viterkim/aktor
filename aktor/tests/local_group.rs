#![cfg(all(feature = "tokio", feature = "local"))]

use aktor::{
    AktorAtStop, AktorJobError, AktorKind, AktorLocalMainSetup, AktorMainSetup, AktorNew,
    aktor_main, call::PushRequest, local,
};
use er::*;
use local_closure::local_call;
use std::{cell::Cell, rc::Rc, time::Duration};

#[path = "support/local_call.rs"]
mod local_closure;

#[tokio::test]
async fn local_job_receipts() -> ErTest {
    let executor = tokio::task::LocalSet::new();
    executor
        .run_until(async {
            let (sent, received) = tokio::sync::oneshot::channel();
            let app =
                aktor_main(AktorMainSetup {
                    start: async |app| {
                        app.start(AktorNew {
                    name: "jobs".into(),
                    kind: AktorKind::TokioLocal { stuck: aktor::AktorStuck::Cancel,
                        executor: &executor,
                    },
                    start: aktor::AktorStart::Ready(async move || {
                        aktor::aktor_spawn(
                            async move { sent.send(()).expect("job receiver is alive") },
                            AktorAtStop::MustFinish,
                        );
                    }),
                    end: (),
                }, ()).await
                    },
                    on_failure: Box::new(|(_, report)| eprintln!("{report}")),
                    on_close: Box::new(|_| {}),
                    grace: Duration::from_secs(5),
                    process: aktor::AktorProcess::KeepRunning,
                })
                .await
                .er_test()?;

            let first = app.spawn(async {}, AktorAtStop::MustFinish);

            app.close_now().await.er_test()?;
            let failure = er_assert_err!(app.spawn(async {}, AktorAtStop::MustFinish).await);
            assert_eq!(failure.0, AktorJobError::NeverRan);

            first.await.er_test()?;
            received.await?;
            ErTest::Ok(())
        })
        .await
}

#[tokio::test]
async fn end_waits_for_a_cut_job() -> ErTest {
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
            let (tell, told) = tokio::sync::oneshot::channel();
            let actor = AktorNew {
                name: "local".into(),
                kind: AktorKind::Local {
                    stuck: aktor::AktorStuck::Cancel,
                },
                start: aktor::AktorStart::Ready(async || ()),
                end: move |()| tell.send(seen.get()).unwrap(),
            };
            let app = aktor_main(AktorLocalMainSetup {
                failure_ids: core::num::NonZeroU128::MIN,
                on_failure: |(_, report)| std::eprintln!("{report}"),
                clock: local::clock::Tokio,
                spawn: |future| {
                    tokio::task::spawn_local(future);
                },
                start: async |app| app.start(actor, ()).await,
                on_close: |_| {},
                grace: Duration::from_secs(5),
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
            assert!(told.await?);
            ErTest::Ok(())
        })
        .await
}

#[tokio::test(start_paused = true)]
async fn drop_before_next_end() -> ErTest {
    use tokio::sync::oneshot::{self, error::TryRecvError};

    tokio::task::LocalSet::new()
        .run_until(async {
            let (held, released) = oneshot::channel::<()>();
            let closed = Rc::new(Cell::new(false));
            let observed = closed.clone();

            let reader = AktorNew {
                name: "reader".into(),
                kind: AktorKind::Local {
                    stuck: aktor::AktorStuck::Cancel,
                },
                start: aktor::AktorStart::Ready(move || core::future::ready(released)),
                end: async move |mut released: oneshot::Receiver<()>| {
                    observed.set(released.try_recv() == Err(TryRecvError::Closed));
                },
            };
            let writer = AktorNew {
                name: "writer".into(),
                kind: AktorKind::Local {
                    stuck: aktor::AktorStuck::Cancel,
                },
                start: aktor::AktorStart::Ready(move || core::future::ready(held)),
                end: async |held: oneshot::Sender<()>| {
                    core::future::pending::<()>().await;
                    drop(held);
                },
            };

            let app = aktor_main(AktorLocalMainSetup {
                failure_ids: core::num::NonZeroU128::MIN,
                on_failure: |(_, report)| std::eprintln!("{report}"),
                clock: local::clock::Tokio,
                spawn: |future| {
                    tokio::task::spawn_local(future);
                },
                start: async |app| {
                    app.start(reader, ()).await;
                    app.start(writer, ()).await;
                },
                on_close: |_| {},
                grace: Duration::from_secs(1),
            })
            .await
            .er_test()?;
            drop(app.close_now().await);

            assert!(closed.get());

            ErTest::Ok(())
        })
        .await?;

    Ok(())
}

#[tokio::test]
async fn blocked_call_takes_the_blame() -> ErTest {
    let executor = tokio::task::LocalSet::new();
    executor
        .run_until(async {
            let actor = |name: &str| AktorNew {
                name: name.into(),
                kind: AktorKind::TokioLocal {
                    stuck: aktor::AktorStuck::Cancel,
                    executor: &executor,
                },
                start: aktor::AktorStart::Ready(async || ()),
                end: (),
            };
            let (release, blocked) = std::sync::mpsc::channel::<()>();
            let app = aktor_main(AktorMainSetup {
                start: async |app| {
                    let blocking = app.start(actor("blocking"), ()).await;
                    app.start(actor("waiting"), ()).await;

                    blocking
                },
                on_failure: Box::new(|(_, report)| eprintln!("{report}")),
                on_close: Box::new(move |_| drop(release)),
                grace: Duration::from_millis(100),
                process: aktor::AktorProcess::KeepRunning,
            })
            .await
            .er_test()?;

            let work = async move |_: &mut ()| {
                let _ = blocked.recv();
            };
            drop(local_call(&app, work).push());

            let (error, report) = app.close_now().await.unwrap_err();
            assert_eq!(error.still_running, ["blocking"], "{report}");
            ErTest::Ok(())
        })
        .await
}

#[tokio::test]
async fn lost_set_reports_the_state() -> ErTest {
    struct Broken;
    impl Drop for Broken {
        fn drop(&mut self) {
            panic!("application destructor failed");
        }
    }

    let executor = tokio::task::LocalSet::new();
    let app = executor
        .run_until(aktor_main(AktorMainSetup {
            start: async |app| {
                let database = AktorNew {
                    name: "database".into(),
                    kind: AktorKind::TokioLocal {
                        stuck: aktor::AktorStuck::Cancel,
                        executor: &executor,
                    },
                    start: aktor::AktorStart::Ready(async || Broken),
                    end: (),
                };
                app.start(database, ()).await
            },
            on_failure: Box::new(|(_, report)| eprintln!("{report}")),
            on_close: Box::new(|_| {}),
            grace: Duration::from_secs(5),
            process: aktor::AktorProcess::KeepRunning,
        }))
        .await
        .er_test()?;

    drop(executor);
    let report = app.closed().await.unwrap_err().1;

    assert!(report.contains("application destructor failed"), "{report}");
    Ok(())
}
