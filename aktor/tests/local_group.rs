#![cfg(all(feature = "tokio", feature = "local"))]

use aktor::{
    AktorHooks, AktorJob, AktorJobError, AktorKind, AktorNew, AktorSetup, aktor_start, local,
    operation::Operation,
};
use er::*;
use std::{cell::Cell, rc::Rc, time::Duration};

struct DropFailure {
    dropped: Rc<Cell<bool>>,
    fails: bool,
}
impl Drop for DropFailure {
    fn drop(&mut self) {
        self.dropped.set(true);

        if self.fails {
            panic!("application destructor failed");
        }
    }
}

#[tokio::test]
async fn local_job_receipts() -> ErTest {
    let executor = tokio::task::LocalSet::new();
    executor
        .run_until(async {
            let (sent, received) = tokio::sync::oneshot::channel();
            let (app, _) = aktor_start(AktorSetup {
                actors: AktorNew {
                    name: "jobs".into(),
                    kind: AktorKind::TokioLocal {
                        executor: &executor,
                    },
                    start: aktor::AktorStart::Ready(async move || {
                        aktor::aktor_spawn(
                            async move { sent.send(()).expect("job receiver is alive") },
                            AktorJob::FinishBeforeEnd,
                        );
                    }),
                    end: (),
                    hooks: AktorHooks::NONE,
                    capacity: 1,
                },
                on_close: |_| {},
                grace: aktor::AktorGrace {
                    duration: Duration::from_secs(5),
                    process: aktor::AktorProcess::KeepRunning,
                },
            })
            .await
            .er_test()?;

            let first = app.spawn(async {}, AktorJob::FinishBeforeEnd);
            let second = app.spawn(async {}, AktorJob::FinishBeforeEnd);

            app.close_now().await;
            let failure = er_assert_err!(app.spawn(async {}, AktorJob::FinishBeforeEnd).await);
            assert_eq!(failure.0, AktorJobError::Unfinished);

            first.await.er_test()?;
            second.await.er_test()?;
            received.await?;
            ErTest::Ok(())
        })
        .await
}

#[tokio::test]
async fn shutdown() -> ErTest {
    tokio::task::LocalSet::new()
        .run_until(async {
            for fault in 0..7 {
                let cleaned = Rc::new(Cell::new(0));
                let clean = cleaned.clone();
                let checked = cleaned.clone();
                let hooks = Rc::new(Cell::new(0));
                let called = hooks.clone();
                let observed = Rc::new(std::cell::OnceCell::new());
                let final_report = observed.clone();
                let released = Rc::new(Cell::new(false));
                let release = released.clone();
                let held = (fault == 3).then(|| DropFailure {
                    dropped: Rc::new(Cell::new(false)),
                    fails: true,
                });
                let actors = aktor_start(AktorSetup {
                    actors: AktorNew {
                        name: "local shutdown hook".into(),
                        kind: AktorKind::Local::<local::clock::Tokio, _, _>(|future| {
                            tokio::task::spawn_local(future);
                            Ok::<(), ((), String)>(())
                        }),
                        start: aktor::AktorStart::Ready(async || ()),
                        end: async move |_| {
                            core::future::poll_fn(|cx| {
                                if release.get() {
                                    core::task::Poll::Ready(())
                                } else {
                                    cx.waker().wake_by_ref();
                                    core::task::Poll::Pending
                                }
                            })
                            .await;
                            tokio::task::yield_now().await;
                            clean.set(clean.get() + 1);

                            if fault == 6 {
                                panic!("local cleanup sentinel");
                            }
                            if fault >= 4 {
                                Err(((), "local cleanup sentinel".into()))
                            } else {
                                Ok(())
                            }
                        },
                        hooks: AktorHooks::NONE,
                        capacity: 32,
                    },
                    on_close: move |report: aktor::AktorShutdownReport| {
                        called.set(called.get() + 1);
                        assert_eq!(checked.get(), 1);
                        final_report.set(report.to_string()).unwrap();
                        drop(held);
                    },
                    grace: Duration::from_secs(5),
                });
                let (actors, _) = actors.await.er_test()?;

                let (entered, running) = tokio::sync::oneshot::channel();

                actors.spawn(
                    async move {
                        let captured = DropFailure {
                            dropped: released,
                            fails: false,
                        };
                        entered.send(()).unwrap();
                        core::future::pending::<()>().await;
                        drop(captured);
                    },
                    aktor::AktorJob::DropAtStop,
                );

                running.await.er_test()?;

                let operation = Operation {
                    name: "local query",
                    caller: std::panic::Location::caller(),
                };
                let domain = local::Request::new(
                    &actors,
                    operation,
                    async |_: &mut (), ()| Err::<(), _>("query refused"),
                    (),
                )
                .await;

                assert_eq!(domain, Err("query refused"));
                assert!(
                    futures_util::FutureExt::now_or_never(actors.wait_until_closed()).is_none()
                );

                if fault == 1 || fault == 2 || fault == 5 {
                    let request = local::Request::new(
                        &actors,
                        operation,
                        async |_: &mut (), ()| panic!("local owner failed"),
                        (),
                    );

                    if fault == 1 {
                        drop(request.send().await);
                    } else {
                        request.cast().await;
                    }

                    assert!(actors.wait_until_closed().await.failed());
                }

                let report = tokio::time::timeout(Duration::from_secs(2), actors.close_now())
                    .await
                    .expect("shutdown hook stalled");

                assert_eq!(hooks.get(), 1);

                assert_eq!(observed.get(), Some(&report.to_string()));
                assert_eq!(report.failed(), fault != 0 && fault != 3, "{report}");

                if fault >= 4 {
                    assert_eq!(
                        report.to_string().matches("local cleanup sentinel").count(),
                        1
                    );
                }

                if fault == 1 || fault == 2 || fault == 5 {
                    assert!(report.to_string().contains("local owner failed"));
                }

                assert_eq!(actors.close_now().await.to_string(), report.to_string());
                assert_eq!(hooks.get(), 1);
            }

            ErTest::Ok(())
        })
        .await?;

    Ok(())
}

#[tokio::test(start_paused = true)]
async fn drop_before_next_end() -> ErTest {
    tokio::task::LocalSet::new()
        .run_until(async {
            let (held, released) = tokio::sync::oneshot::channel::<()>();
            let kind = || {
                AktorKind::Local::<local::clock::Tokio, _, _>(|future| {
                    tokio::task::spawn_local(future);
                    Ok::<(), ((), String)>(())
                })
            };

            let reader = AktorNew {
                name: "reader".into(),
                kind: kind(),
                start: aktor::AktorStart::Ready(move || core::future::ready(released)),
                end: async |released: tokio::sync::oneshot::Receiver<()>| {
                    assert!(released.await.is_err());
                },
                hooks: AktorHooks::NONE,
                capacity: 1,
            };
            let writer = AktorNew {
                name: "writer".into(),
                kind: kind(),
                start: aktor::AktorStart::Ready(move || core::future::ready(held)),
                end: async |held: tokio::sync::oneshot::Sender<()>| {
                    core::future::pending::<()>().await;
                    drop(held);
                },
                hooks: AktorHooks::NONE,
                capacity: 1,
            };

            let actors = aktor_start(AktorSetup {
                actors: (reader, writer),
                on_close: |_| {},
                grace: Duration::from_secs(1),
            });
            let (actors, _) = actors.await.er_test()?;
            let report = actors.close_now().await;

            assert!(report.failed());

            ErTest::Ok(())
        })
        .await?;

    Ok(())
}
