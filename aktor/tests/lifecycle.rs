#[cfg(feature = "testing")]
#[path = "support/call.rs"]
mod closure;

use aktor::*;
use er::*;
use std::{io, sync::Arc, time::Duration};

async fn open() -> Result<u32, (core::convert::Infallible, String)> {
    Ok(31)
}
#[derive(Er)]
struct CloseErr {
    value: u32,
}
fn close(value: u32) -> Result<(), (CloseErr, String)> {
    er_bail!(
        value,
        [
            io::Error::new(io::ErrorKind::WriteZero, "flush sentinel"),
            io::Error::new(io::ErrorKind::PermissionDenied, "journal sentinel"),
        ],
    )
}

#[tokio::test]
async fn direct() -> ErTest {
    let actors = aktor_start(AktorSetup {
        actors: AktorNew {
            name: "tree".into(),
            kind: AktorKind::TokioThread(AktorStuck::Kill),
            start: AktorStart::Try(open),
            end: close,
            hooks: AktorHooks::NONE,
            capacity: 32,
        },
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(5),
            stuck: AktorGroupStuck::KeepRunning,
        },
    });
    let (actors, _) = actors.await.er_test()?;

    actors.close_now();
    let report = actors.wait_until_closed().await;

    assert!(report.to_string().contains("flush sentinel"));
    assert_eq!(report.to_string().matches("journal sentinel").count(), 1);

    Ok(())
}

#[tokio::test]
async fn rollback() -> ErTest {
    #[derive(Er)]
    struct OpenErr {
        value: u32,
    }

    let tree = er_new!(OpenErr::new(17_u32), io::Error::other("open sentinel"));
    let cleaned = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let cleanup = cleaned.clone();
    let (acquired, ready) = tokio::sync::oneshot::channel();
    let actors = aktor_start(AktorSetup {
        actors: (
            AktorNew {
                name: "ready".into(),
                kind: AktorKind::TokioThread(AktorStuck::Kill),
                start: AktorStart::Try(async move || {
                    let value = open().await?;
                    acquired.send(()).unwrap();
                    Ok::<_, (core::convert::Infallible, String)>(value)
                }),
                end: async move |value| {
                    cleanup.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    close(value)
                },
                hooks: AktorHooks::NONE,
                capacity: 32,
            },
            AktorNew {
                name: "journal".into(),
                kind: AktorKind::TokioThread(AktorStuck::Kill),
                start: AktorStart::Try(async move || {
                    ready.await.unwrap();
                    Err::<(), _>(tree)
                }),
                end: (),
                hooks: AktorHooks::NONE,
                capacity: 32,
            },
        ),
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(5),
            stuck: AktorGroupStuck::KeepRunning,
        },
    });

    let (error, error_report) = er_assert_err!(actors.await);
    assert!(matches!(
        &error,
        AktorStartError::Initializer {
            error: AktorBranch::Second(OpenErr { value: 17 }),
            ..
        }
    ));
    assert_eq!(cleaned.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert_eq!(error_report.matches("open sentinel").count(), 1);
    assert!(error_report.contains("journal sentinel"));

    Ok(())
}

#[tokio::test]
async fn task() -> ErTest {
    let actors = aktor_start(AktorSetup {
        actors: AktorNew {
            name: "task tree".into(),
            kind: AktorKind::TokioTask {
                stuck: AktorStuck::Kill,
                runtime: tokio::runtime::Handle::current(),
            },
            start: AktorStart::Try(open),
            end: close,
            hooks: AktorHooks::NONE,
            capacity: 32,
        },
        on_close: async |_| {},
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(5),
            stuck: AktorGroupStuck::KeepRunning,
        },
    });
    let (actors, _) = actors.await.er_test()?;
    actors.close_now();
    let report = actors.wait_until_closed().await;

    assert_eq!(report.to_string().matches("journal sentinel").count(), 1);

    Ok(())
}

#[tokio::test]
async fn reports() -> ErTest {
    let failure = er_new!(
        CloseErr { value: 1 },
        [io::Error::other(
            "entry sentinel\nfirst cause\nsecond cause",
        )],
    );

    let started = aktor_start(AktorSetup {
        actors: AktorNew {
            name: "report".into(),
            kind: AktorKind::TokioThread(AktorStuck::Kill),
            start: AktorStart::Ready(async || ()),
            end: move |_| Err::<(), _>(failure),
            hooks: AktorHooks::NONE,
            capacity: 1,
        },
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(1),
            stuck: AktorGroupStuck::KeepRunning,
        },
    });
    let (started, _) = started.await.er_test()?;
    started.close_now();
    let report = started.wait_until_closed().await;

    assert!(report.to_string().contains("entry sentinel"));
    assert_eq!(report.to_string().matches("entry sentinel").count(), 1);

    Ok(())
}

#[tokio::test]
async fn definition() -> ErTest {
    fn definition() -> impl AktorDefinition<Aktor<u32>> {
        AktorNew {
            name: "definition".into(),
            kind: AktorKind::TokioThread(AktorStuck::Kill),
            start: AktorStart::Ready(async || 31),
            end: async |_| {},
            hooks: AktorHooks::NONE,
            capacity: 32,
        }
    }
    let actors = aktor_start(AktorSetup {
        actors: definition(),
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(5),
            stuck: AktorGroupStuck::KeepRunning,
        },
    });
    let (actors, _) = actors.await.er_test()?;

    actors.close_now();
    assert!(!actors.wait_until_closed().await.failed());

    Ok(())
}

#[cfg(feature = "local")]
#[tokio::test]
async fn local() -> ErTest {
    let executor = tokio::task::LocalSet::new();
    executor
        .run_until(async {
            let payload = std::rc::Rc::new(47);
            let original = payload.clone();
            let (handle, owner) = local::channel::<(), (), ()>(1).unwrap();
            let job_error = original.clone();
            let job = handle.spawn(
                async move { Err::<(), _>((job_error, String::new())) },
                AktorJob::FinishBeforeEnd,
            );
            drop(handle.shutdown());
            let (owner, job) = tokio::join!(owner.run((), async |_| Ok(())), job.into_future());
            owner.er_test()?;
            let (error, report) = er_assert_err!(job);
            let AktorJobError::Application(error) = error else {
                panic!("{report}");
            };
            assert!(std::rc::Rc::ptr_eq(&error, &original));

            let actors = aktor_start(AktorSetup {
                actors: AktorNew {
                    name: "local payload".into(),
                    kind: AktorKind::TokioLocal(&executor),
                    start: AktorStart::Try(open),
                    end: move |_| Err((payload.clone(), format!("local error {payload}"))),
                    hooks: AktorHooks::NONE,
                    capacity: 32,
                },
                on_close: |_| {},
                grace: aktor::AktorGrace {
                    duration: Duration::from_secs(5),
                    stuck: AktorGroupStuck::KeepRunning,
                },
            });
            let (actors, _) = actors.await.er_test()?;
            let completed = (*actors).completion();
            actors.close_now();
            let report = actors.wait_until_closed().await;
            assert_eq!(report.to_string().matches("local error 47").count(), 1);
            let (error, completion_text) = er_assert_err!((&completed).await);
            let local::OwnerError::Cleanup(data) = &*error.cause else {
                panic!("local cleanup value lost");
            };

            assert!(std::rc::Rc::ptr_eq(data, &original));
            assert!(completion_text.contains("local error 47"));

            let startup_payload = original.clone();
            let attempt = aktor_start(AktorSetup {
                actors: AktorNew {
                    name: "local startup".into(),
                    kind: AktorKind::TokioLocal(&executor),
                    start: AktorStart::Try(async move || {
                        Err::<(), _>(((), format!("local error {startup_payload}")))
                    }),
                    end: (),
                    hooks: AktorHooks::NONE,
                    capacity: 32,
                },
                on_close: |_| {},
                grace: aktor::AktorGrace {
                    duration: Duration::from_secs(5),
                    stuck: AktorGroupStuck::KeepRunning,
                },
            });
            let (failed, failed_report) = er_assert_err!(attempt.await);
            assert!(matches!(failed, AktorStartError::Initializer { .. }));
            assert_eq!(failed_report.matches("local error 47").count(), 1);
            ErTest::Ok(())
        })
        .await?;

    Ok(())
}

#[tokio::test]
async fn validation() -> ErTest {
    use std::sync::atomic::{AtomicBool, Ordering};

    async fn check<Path, Setups>(actors: Setups, capacity: usize)
    where
        Setups: AktorActors<Path, Group = AktorGroup>,
    {
        let (seen, callback) = tokio::sync::oneshot::channel();
        let startup = aktor_start(AktorSetup {
            actors,
            on_close: move |report| {
                seen.send(report).unwrap();
            },
            grace: aktor::AktorGrace {
                duration: Duration::from_secs(5),
                stuck: AktorGroupStuck::KeepRunning,
            },
        });
        let (_, report) = startup.await.err().expect("invalid setup succeeded");

        assert!(
            report.contains(&format!("InvalidCapacity({capacity})")),
            "{report}"
        );

        assert!(!report.contains("aktor/src/"), "{report}");
        assert!(callback.await.is_err());
    }

    for sibling in [false, true] {
        let invalid = AktorNew {
            name: "invalid".into(),
            kind: AktorKind::TokioThread(AktorStuck::Kill),
            start: AktorStart::Ready(async || 0_u32),
            end: (),
            hooks: AktorHooks::NONE,
            capacity: 0,
        };
        let entered = Arc::new(AtomicBool::new(false));
        let entry = entered.clone();

        if sibling {
            let healthy = AktorNew {
                name: "healthy".into(),
                kind: AktorKind::TokioThread(AktorStuck::Kill),
                start: AktorStart::Ready(async move || entry.store(true, Ordering::SeqCst)),
                end: (),
                hooks: AktorHooks::NONE,
                capacity: 32,
            };

            check(((), (healthy, invalid), ()), 0).await;
            assert!(!entered.load(Ordering::SeqCst));
        } else {
            check(invalid, 0).await;
        }
    }

    check(
        AktorNew {
            name: "invalid".into(),
            kind: AktorKind::TokioTask {
                stuck: AktorStuck::Kill,
                runtime: tokio::runtime::Handle::current(),
            },
            start: AktorStart::Ready(async || ()),
            end: (),
            hooks: AktorHooks::NONE,
            capacity: usize::MAX,
        },
        usize::MAX,
    )
    .await;

    Ok(())
}

#[cfg(feature = "testing")]
#[tokio::test]
async fn startup_during_shutdown() -> ErTest {
    use tokio::sync::Notify;

    let (seen, callback) = tokio::sync::oneshot::channel();
    let started = aktor_start(AktorSetup {
        actors: AktorNew {
            name: "running".into(),
            kind: AktorKind::TokioThread(AktorStuck::Kill),
            start: AktorStart::Ready(async || ()),
            end: (),
            hooks: AktorHooks::NONE,
            capacity: 32,
        },
        on_close: move |report| {
            seen.send(report).unwrap();
        },
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(1),
            stuck: AktorGroupStuck::KeepRunning,
        },
    });
    let (started, _) = started.await.er_test()?;
    let closing = started.wait_until_closed();
    let actor = &started;
    let entered = Arc::new(Notify::new());
    let begin = entered.clone();
    let spawning = aktor::aktor_run(
        &started,
        aktor::AktorRunnerSetup {
            actors: aktor::AktorNew {
                name: "starting".into(),
                kind: AktorKind::TokioTask {
                    stuck: aktor::AktorStuck::Leave,
                    runtime: tokio::runtime::Handle::current(),
                },
                start: AktorStart::Ready(async move || {
                    begin.notify_one();
                    core::future::pending::<()>().await
                }),
                end: (),
                hooks: AktorHooks::NONE,
                capacity: 32,
            },
            grace: Duration::from_secs(1),
            on_close: |_| {},
        },
    );
    let mut startup = Box::pin(spawning);

    tokio::select! {
        _ = &mut startup => panic!("startup escaped its gate"),
        _ = entered.notified() => {},
    }

    closure::call(actor, async |_| panic!("primary operation sentinel"))
        .cast()
        .await;
    let (error, _) = er_assert_err!(startup.await);
    assert!(matches!(error, aktor::AktorStartError::Failed));

    for report in [callback.await.er_test()?, closing.await] {
        assert_eq!(
            report
                .to_string()
                .matches("primary operation sentinel")
                .count(),
            1
        );
    }

    Ok(())
}
