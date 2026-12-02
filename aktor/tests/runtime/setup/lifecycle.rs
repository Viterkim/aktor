use super::*;
use std::time::Duration;

#[cfg(feature = "embassy_cross_core")]
#[tokio::test]
async fn cleanup_primary() -> ErTest {
    use futures_util::FutureExt;
    use std::panic::AssertUnwindSafe;
    struct Hook;
    impl Drop for Hook {
        fn drop(&mut self) {
            panic!("hook drop died");
        }
    }

    let (handle, mut owner) = cross_core::channel::<u32>(1).unwrap();
    let hook = Hook;

    owner.hooks.before_each = Some(Box::new(move |_, _| {
        std::hint::black_box(&hook);
    }));
    drop(handle.shutdown());

    let result = er_assert_err!(
        AssertUnwindSafe(owner.run_with(
            async || Ok(7),
            async |_| -> Result<(), _> { panic!("cleanup died") },
        ))
        .catch_unwind()
        .await
    );

    assert_eq!(result.downcast_ref::<&str>(), Some(&"cleanup died"));
    er_assert_err!(
        handle.completion().await,
        cross_core::OwnerError::Completion
    );

    Ok(())
}

#[cfg(feature = "local")]
struct QueuedDrop;
#[cfg(feature = "local")]
impl Drop for QueuedDrop {
    fn drop(&mut self) {
        panic!("queued input drop died");
    }
}

#[cfg(feature = "local")]
#[tokio::test]
async fn queued_drop_primary() -> ErTest {
    use futures_util::FutureExt;
    use std::panic::AssertUnwindSafe;

    let (handle, owner) = local::channel::<u32, (), ()>(2).unwrap();
    let operation = operation::Operation {
        name: "panic",
        caller: std::panic::Location::caller(),
    };

    local::Request::new(
        &handle,
        operation,
        async |_: &mut u32, ()| panic!("operation died"),
        (),
    )
    .cast()
    .await
    .er_test()?;

    local::Request::new(
        &handle,
        operation,
        async |_: &mut u32, _: QueuedDrop| {},
        QueuedDrop,
    )
    .cast()
    .await
    .er_test()?;

    let cleaned = Rc::new(Cell::new(0));
    let cleanup = cleaned.clone();
    let completion = owner.completion();
    let payload = er_assert_err!(
        AssertUnwindSafe(owner.run(7, async move |_| {
            cleanup.set(cleanup.get() + 1);
            Ok(())
        }))
        .catch_unwind()
        .await
    );

    assert_eq!(payload.downcast_ref::<&str>(), Some(&"operation died"));
    assert_eq!(cleaned.get(), 1);
    let (error, report) = er_assert_err!((&completion).await);
    assert!(
        matches!(&*error.cause, local::OwnerError::Runner),
        "{report}"
    );
    #[cfg(feature = "embassy_cross_core")]
    {
        #[aktor]
        async fn crash(_: &mut u32) {
            panic!("operation died");
        }
        #[aktor]
        async fn discard(_: &mut u32, _: QueuedDrop) {}

        let (handle, owner) = cross_core::channel::<u32>(2).unwrap();

        crash(&handle).cast().await.er_test()?;
        discard(&handle, QueuedDrop).cast().await.er_test()?;

        let payload = er_assert_err!(
            AssertUnwindSafe(owner.run_with(async || Ok(7), async |_| Ok(())))
                .catch_unwind()
                .await
        );

        assert_eq!(payload.downcast_ref::<&str>(), Some(&"operation died"));
        er_assert_err!(
            handle.completion().await,
            cross_core::OwnerError::Completion
        );
    }

    Ok(())
}

#[cfg(feature = "std_thread")]
#[tokio::test]
async fn data() -> ErTest {
    #[derive(Er)]
    struct CloseErr {
        value: u32,
    }

    let started = aktor_start(AktorSetup {
        actors: (
            AktorNew {
                name: "typed counter".into(),
                kind: AktorKind::TokioThread(AktorStuck::Kill),
                start: aktor::AktorStart::Ready(async || 17_u32),
                end: async |_: u32| Err(((), String::from("cleanup data"))),
                hooks: AktorHooks::NONE,
                capacity: 32,
            },
            AktorNew {
                name: "ordinary cleanup".into(),
                kind: AktorKind::StdThread(AktorStuck::Kill),
                start: aktor::AktorStart::Ready(async || 31_u32),
                end: async |value| -> Result<(), (CloseErr, String)> {
                    er_bail!(
                        CloseErr { value },
                        [
                            std::io::Error::other("flush failed"),
                            std::io::Error::other("journal failed"),
                        ],
                    )
                },
                hooks: AktorHooks::NONE,
                capacity: 32,
            },
        ),
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(1),
            stuck: aktor::AktorGroupStuck::KeepRunning,
        },
    });
    let (started, _) = started.await.er_test()?;
    started.close_now();
    let report = started.wait_until_closed().await.to_string();
    assert!(report.contains("cleanup data"));
    assert!(report.contains("journal failed"));
    assert_eq!(report.matches("flush failed").count(), 1);

    let cleaned = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = cleaned.clone();
    let (opened, acquired) = tokio::sync::oneshot::channel();
    let attempt = aktor_start(AktorSetup {
        actors: (
            AktorNew {
                name: "ready".into(),
                kind: AktorKind::TokioThread(AktorStuck::Kill),
                start: aktor::AktorStart::Ready(async move || {
                    opened.send(()).unwrap();
                    0_u32
                }),
                end: async move |_: u32| {
                    counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    Err(((), String::from("rollback cleanup refused")))
                },
                hooks: AktorHooks::NONE,
                capacity: 32,
            },
            AktorNew {
                name: "failed".into(),
                kind: AktorKind::StdThread(AktorStuck::Kill),
                start: aktor::AktorStart::Try(async move || {
                    acquired.await.unwrap();
                    Err::<u32, _>(((), String::from("setup data")))
                }),
                end: (),
                hooks: AktorHooks::NONE,
                capacity: 32,
            },
        ),
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(5),
            stuck: aktor::AktorGroupStuck::KeepRunning,
        },
    });
    let result = attempt.await;

    let (failure, printed) = er_assert_err!(result);
    assert_eq!(printed.matches("setup data").count(), 1);
    assert_eq!(printed.matches("rollback cleanup refused").count(), 1);
    assert!(matches!(failure, AktorStartError::Initializer { .. }));
    assert_eq!(cleaned.load(std::sync::atomic::Ordering::SeqCst), 1);

    Ok(())
}

#[cfg(feature = "local")]
#[tokio::test]
async fn diagnostic() -> ErTest {
    let executor = tokio::task::LocalSet::new();

    executor
        .run_until(async {
            for rollback in [true, false] {
                let actors = aktor_start(AktorSetup {
                    actors: (
                        AktorNew {
                            name: "cleanup only".into(),
                            kind: AktorKind::TokioLocal(&executor),
                            start: aktor::AktorStart::Ready(async || ()),
                            end: async |_: ()| Err(((), String::from("cleanup refused"))),
                            hooks: AktorHooks::NONE,
                            capacity: 32,
                        },
                        AktorNew {
                            name: "sibling".into(),
                            kind: AktorKind::TokioLocal(&executor),
                            start: aktor::AktorStart::Try(async move || {
                                if rollback {
                                    Err::<(), _>(((), String::from("setup refused")))
                                } else {
                                    Ok(())
                                }
                            }),
                            end: (),
                            hooks: AktorHooks::NONE,
                            capacity: 32,
                        },
                    ),
                    on_close: |_| {},
                    grace: aktor::AktorGrace {
                        duration: Duration::from_secs(5),
                        stuck: aktor::AktorGroupStuck::KeepRunning,
                    },
                });

                let report = match actors.await {
                    Err((_, text)) => text,
                    Ok((actors, _)) => {
                        actors.close_now();
                        actors.wait_until_closed().await.to_string()
                    }
                };
                assert_eq!(report.to_string().matches("cleanup refused").count(), 1);
            }

            ErTest::Ok(())
        })
        .await?;

    let executor = Rc::new(tokio::task::LocalSet::new());
    executor
        .run_until(async {
            let spawn = executor.clone();
            let started = aktor_start(AktorSetup {
                actors: AktorNew {
                    name: "driven cleanup only".into(),
                    kind: AktorKind::Local::<local::clock::Tokio, _, _>(move |future| {
                        spawn.spawn_local(future);
                        Ok::<(), ((), String)>(())
                    }),
                    start: aktor::AktorStart::Ready(async || ()),
                    end: async |_| Err::<(), _>(((), String::from("cleanup refused"))),
                    hooks: AktorHooks::NONE,
                    capacity: 1,
                },
                on_close: |_| {},
                grace: Duration::from_secs(5),
            });
            let (started, _) = started.await.er_test()?;

            started.close_now();
            let report = started.wait_until_closed().await;
            assert_eq!(
                report.to_string().matches("cleanup refused").count(),
                1,
                "{report}"
            );

            ErTest::Ok(())
        })
        .await?;

    Ok(())
}

#[cfg(feature = "local")]
#[tokio::test]
async fn local_data() -> ErTest {
    use std::error::Error;

    struct Data(Rc<Cell<u32>>);

    fn assert_reportable<E: Error + Send + Sync + 'static>() {}
    assert_reportable::<local::OwnerError>();

    async fn completion<E>(
        completion: &local::Completion<E>,
    ) -> Result<(), (local::OwnerError, String)> {
        completion
            .await
            .map_err(|(error, report)| (error.without_data(), report))
    }

    async fn owned_completion<E: 'static>(
        completion: local::Completion<E>,
    ) -> Result<(), (local::OwnerError, String)> {
        completion
            .await
            .map_err(|(error, report)| (error.without_data(), report))
    }

    for setup_failure in [true, false] {
        let (handle, owner) = local::channel::<(), Data, ()>(1).unwrap();
        let opening = owner.startup();
        let completed = owner.completion();
        let value = Rc::new(Cell::new(17));
        let data = Data(value.clone());
        handle.shutdown();

        let result = if setup_failure {
            owner
                .run_with(
                    async move || Err((data, "local data".into())),
                    async |_| Ok(()),
                )
                .await
        } else {
            owner
                .run((), async move |_| Err((data, "local data".into())))
                .await
        };

        let (error, report) = er_assert_err!(result);
        let error: Box<dyn Error + Send + Sync> = error.into();
        assert!(!error.er_report().contains("local data"));
        er_assert_err!(completion(&completed).await, error if matches!(error, local::OwnerError::Setup(())) == setup_failure && matches!(error, local::OwnerError::Cleanup(())) != setup_failure);
        er_assert_err!(
            owned_completion(completed.clone()).await,
            local::OwnerError::Setup(()) | local::OwnerError::Cleanup(())
        );

        let (typed, _) = er_assert_err!((&completed).await);
        let (observed, _) = er_assert_err!(completed.clone().await);
        assert!(Rc::ptr_eq(&typed.cause, &observed.cause));
        let local_report: Box<dyn Error> = typed.clone().into();
        assert!(!local_report.er_report().contains("local data"));
        let data = match &*typed.cause {
            local::OwnerError::Setup(error) | local::OwnerError::Cleanup(error) => error,
            error => panic!("unexpected lifecycle error: {error}"),
        };
        assert!(Rc::ptr_eq(&data.0, &value));

        if setup_failure {
            er_assert_err!(opening.await, local::OwnerError::Setup(()));
        } else {
            opening.await.er_test()?;
        }

        drop((typed, observed, local_report, completed, handle));
        assert!(
            std::thread::spawn(move || report)
                .join()
                .unwrap()
                .contains("local data")
        );
    }

    let data = Cell::new(13);
    let (handle, owner) = local::channel::<(), &Cell<u32>, ()>(1).unwrap();
    let opening = owner.startup();
    let completed = owner.completion();
    let (_, report) = er_assert_err!(
        owner
            .run_with(
                async || Err((&data, "borrowed setup data".into())),
                async |_| Ok(()),
            )
            .await
    );

    er_assert_err!(opening.await, local::OwnerError::Setup(()));
    let (typed, _) = er_assert_err!((&completed).await);
    match &*typed.cause {
        local::OwnerError::Setup(error) => assert!(std::ptr::eq(*error, &data)),
        error => panic!("unexpected lifecycle error: {error}"),
    }

    drop((typed, completed, handle));
    assert!(
        std::thread::spawn(move || report)
            .join()
            .unwrap()
            .contains("borrowed setup data")
    );

    Ok(())
}

#[cfg(feature = "local")]
#[tokio::test]
async fn initialization() -> ErTest {
    use futures_util::FutureExt;
    use std::{cell::Cell, panic::AssertUnwindSafe, rc::Rc};

    let executor = tokio::task::LocalSet::new();

    executor
        .run_until(async {
            let cleaned = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let count = cleaned.clone();
            let attempt = aktor_start(AktorSetup {
                actors: (
                    AktorNew {
                        name: "ready sibling".into(),
                        kind: AktorKind::TokioLocal(&executor),
                        start: aktor::AktorStart::Ready(async || ()),
                        end: async move |_| {
                            tokio::task::yield_now().await;
                            count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        },
                        hooks: AktorHooks::NONE,
                        capacity: 32,
                    },
                    AktorNew {
                        name: "panicked setup".into(),
                        kind: AktorKind::TokioLocal(&executor),
                        start: aktor::AktorStart::Try(async || -> Result<(), ((), String)> {
                            panic!("local initialization sentinel")
                        }),
                        end: (),
                        hooks: AktorHooks::NONE,
                        capacity: 32,
                    },
                ),
                on_close: |_| {},
                grace: aktor::AktorGrace {
                    duration: Duration::from_secs(5),
                    stuck: aktor::AktorGroupStuck::KeepRunning,
                },
            });
            let (failed, failed_report) = er_assert_err!(attempt.await);

            assert_eq!(cleaned.load(std::sync::atomic::Ordering::SeqCst), 1);
            assert_eq!(
                failed_report
                    .matches("local initialization sentinel")
                    .count(),
                1,
                "{failed_report}"
            );
            assert!(!failed_report.contains("before cleanup completed"));

            assert!(matches!(failed, AktorStartError::Failed));
            let wrapped = std::fmt::Error.er_save("startup", failed_report);
            assert_eq!(
                wrapped
                    .er_report()
                    .matches("local initialization sentinel")
                    .count(),
                1
            );

            ErTest::Ok(())
        })
        .await?;

    struct Released(Rc<Cell<usize>>, local::Completion<String>);
    impl Drop for Released {
        fn drop(&mut self) {
            assert!((&self.1).into_future().now_or_never().is_none());
            self.0.set(self.0.get() + 1);
        }
    }

    let (_handle, mut owner) = local::channel::<(), String, ()>(1).unwrap();
    let opening = owner.startup();
    let completion = owner.completion();
    let disposed = Rc::new(Cell::new(0));
    let hook = Released(disposed.clone(), owner.completion());
    let cleanup = Released(disposed.clone(), owner.completion());

    owner.hooks.before_each = Some(Box::new(move |_, _| {
        std::hint::black_box(&hook);
    }));
    let result = AssertUnwindSafe(owner.run_with(
        async || -> Result<(), (String, String)> { panic!("retained initialization sentinel") },
        async move |_| {
            std::hint::black_box(&cleanup);
            Ok(())
        },
    ))
    .catch_unwind()
    .await;

    assert!(result.is_err());
    let (ready, _) = er_assert_err!(opening.await);
    let (completed, _) = er_assert_err!((&completion).await);

    assert_eq!(disposed.get(), 2);
    assert!(matches!(&*completed.cause, local::OwnerError::SetupPanic));
    assert!(matches!(ready, local::OwnerError::SetupPanic));

    let (_handle, owner) = local::channel::<(), String, ()>(1).unwrap();
    let opening = owner.startup();
    let completion = owner.completion();

    drop(owner);
    assert!(matches!(
        opening.await,
        Err((local::OwnerError::Cancelled, _))
    ));
    assert!(matches!(
        *er_assert_err!((&completion).await).0.cause,
        local::OwnerError::Cancelled
    ));

    Ok(())
}
