#![cfg(all(feature = "tokio", feature = "local"))]

use aktor::{
    AktorJob, AktorJobError, AktorKind, AktorLocalMainSetup, AktorLocalRequest, AktorMainSetup,
    AktorNew, AktorOperation, aktor_main, local,
};
use er::*;
use std::{cell::Cell, convert::Infallible, rc::Rc, time::Duration};

#[test]
fn unpolled_main() {
    struct Clock;
    impl local::clock::AktorGroupClock for Clock {
        type Deadline = ();

        fn deadline(_: Duration) {
            panic!("clock not running");
        }

        fn wait(_: ()) -> aktor::message::LocalFuture<'static, ()> {
            Box::pin(async {})
        }
    }

    drop(aktor_main(AktorLocalMainSetup {
        clock: Clock,
        spawn: |_| {},
        start: async |_| {},
        on_close: |_| {},
        grace: Duration::from_secs(1),
    }));
}

#[tokio::test]
async fn panic_after_spawn() {
    use futures_util::FutureExt;
    use std::{cell::RefCell, panic::AssertUnwindSafe};

    let queued = Rc::new(RefCell::new(None));
    let driver = queued.clone();
    let starting = aktor_main(AktorLocalMainSetup {
        clock: local::clock::Tokio,
        spawn: move |future| -> () {
            *driver.borrow_mut() = Some(future);
            panic!("after enqueue");
        },
        start: async |_| {},
        on_close: |_| {},
        grace: Duration::from_secs(1),
    });

    assert!(AssertUnwindSafe(starting).catch_unwind().await.is_err());
    let driver = queued.take().unwrap();
    assert!(driver.now_or_never().is_some());
}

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
            let app =
                aktor_main(AktorMainSetup {
                    start: async |app| {
                        app.start(AktorNew {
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
                }, ()).await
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
            for fault in 0..6 {
                let cleaned = Rc::new(Cell::new(0));
                let clean = cleaned.clone();
                let checked = cleaned.clone();
                let hooks = Rc::new(Cell::new(0));
                let called = hooks.clone();
                let observed = Rc::new(std::cell::OnceCell::new());
                let final_report = observed.clone();
                let released = Rc::new(Cell::new(false));
                let release = released.clone();
                let held = (fault == 2).then(|| DropFailure {
                    dropped: Rc::new(Cell::new(false)),
                    fails: true,
                });
                let actors = aktor_main(AktorLocalMainSetup {
                    clock: local::clock::Tokio,
                    spawn: |future| {
                        tokio::task::spawn_local(future);
                    },
                    start: async |app| {
                        app.start(
                            AktorNew {
                                name: "local shutdown hook".into(),
                                kind: AktorKind::Local,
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

                                    if fault == 5 {
                                        panic!("local cleanup sentinel");
                                    }
                                    if fault >= 3 {
                                        Err(((), "local cleanup sentinel".into()))
                                    } else {
                                        Ok(())
                                    }
                                },
                            },
                            (),
                        )
                        .await
                    },
                    on_close: move |report: aktor::AktorShutdownReport| {
                        called.set(called.get() + 1);
                        assert_eq!(checked.get(), 1);
                        final_report.set(report.to_string()).unwrap();
                        drop(held);
                    },
                    grace: Duration::from_secs(5),
                })
                .await
                .er_test()?;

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

                let operation = AktorOperation {
                    name: "local query",
                    caller: std::panic::Location::caller(),
                };

                if fault == 0 {
                    let domain = AktorLocalRequest::new(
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
                }

                if fault == 1 || fault == 4 {
                    let request = AktorLocalRequest::new(
                        &actors,
                        operation,
                        async |_: &mut (), ()| panic!("local owner failed"),
                        (),
                    );

                    drop(request.push());
                    actors.wait_until_closed().await;
                }

                let report = tokio::time::timeout(Duration::from_secs(2), actors.close_now())
                    .await
                    .expect("shutdown hook stalled");

                assert_eq!(observed.get(), Some(&report.to_string()));
                assert_eq!(report.failed(), fault != 0 && fault != 2, "{report}");

                if fault >= 3 {
                    assert_eq!(
                        report.to_string().matches("local cleanup sentinel").count(),
                        1
                    );
                }

                if fault == 1 || fault == 4 {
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
    use tokio::sync::oneshot::{self, error::TryRecvError};

    tokio::task::LocalSet::new()
        .run_until(async {
            let (held, released) = oneshot::channel::<()>();
            let closed = Rc::new(Cell::new(false));
            let observed = closed.clone();

            let reader = AktorNew {
                name: "reader".into(),
                kind: AktorKind::Local,
                start: aktor::AktorStart::Ready(move || core::future::ready(released)),
                end: async move |mut released: oneshot::Receiver<()>| {
                    observed.set(released.try_recv() == Err(TryRecvError::Closed));
                },
            };
            let writer = AktorNew {
                name: "writer".into(),
                kind: AktorKind::Local,
                start: aktor::AktorStart::Ready(move || core::future::ready(held)),
                end: async |held: oneshot::Sender<()>| {
                    core::future::pending::<()>().await;
                    drop(held);
                },
            };

            let app = aktor_main(AktorLocalMainSetup {
                clock: local::clock::Tokio,
                spawn: |future| {
                    tokio::task::spawn_local(future);
                },
                start: async |app| -> Result<(), (Infallible, String)> {
                    app.start(reader, ()).await;
                    app.start(writer, ()).await;

                    Ok(())
                },
                on_close: |_| {},
                grace: Duration::from_secs(1),
            })
            .await
            .er_test()?;
            app.close_now().await;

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
                    executor: &executor,
                },
                start: aktor::AktorStart::Ready(async || ()),
                end: (),
            };
            let (release, blocked) = std::sync::mpsc::channel::<()>();
            let app = aktor_main(AktorMainSetup {
                start: async |app| -> Result<_, (Infallible, String)> {
                    let blocking = app.start(actor("blocking"), ()).await;
                    app.start(actor("waiting"), ()).await;

                    Ok(blocking)
                },
                on_close: move |_| drop(release),
                grace: aktor::AktorGrace {
                    duration: Duration::from_millis(100),
                    process: aktor::AktorProcess::KeepRunning,
                },
            })
            .await
            .er_test()?;

            let operation = AktorOperation {
                name: "blocking query",
                caller: std::panic::Location::caller(),
            };
            let work = async move |_: &mut (), ()| {
                let _ = blocked.recv();
            };
            drop(AktorLocalRequest::new(&app, operation, work, ()).push());

            let report = app.close_now().await.to_string();
            assert!(report.contains("left running at shutdown for blocking"));
            assert!(!report.contains("left running at shutdown for waiting"));
            ErTest::Ok(())
        })
        .await
}
