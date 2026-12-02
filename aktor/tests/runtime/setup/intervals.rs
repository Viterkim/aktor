use super::*;
use std::time::Duration;

#[derive(Er)]
enum BackupErr {
    Open,
    Schema,
}

#[tokio::test]
async fn backup() -> ErTest {
    let (saved, backup) = tokio::sync::oneshot::channel();
    let mut saved = Some(saved);
    let mut destination = rusqlite::Connection::open_in_memory().er_test()?;
    let actors = aktor_start(AktorSetup {
        actors: AktorNew {
            name: "SQLite backup".into(),
            kind: AktorKind::TokioThread(AktorStuck::Kill),
            start: aktor::AktorStart::Try(async || {
                let db = rusqlite::Connection::open_in_memory().er(BackupErr::open)?;

                db.execute_batch("CREATE TABLE saved(value); INSERT INTO saved VALUES(85)")
                    .er(BackupErr::schema)?;
                ErOk::<_, BackupErr>(db)
            }),
            end: (),
            hooks: AktorHooks {
                intervals: vec![AktorInterval::new(
                    Duration::from_millis(1),
                    async move |db: &mut rusqlite::Connection| {
                        let result = (|| {
                            rusqlite::backup::Backup::new(db, &mut destination)?
                                .run_to_completion(5, Duration::ZERO, None)?;
                            destination.query_row("SELECT value FROM saved", [], |row| {
                                row.get::<_, u32>(0)
                            })
                        })();
                        if let Some(saved) = saved.take() {
                            saved.send(result).unwrap();
                        }
                    },
                )],
                before_each: (),
                after_each: (),
            },
            capacity: 32,
        },
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(5),
            stuck: aktor::AktorGroupStuck::KeepRunning,
        },
    });
    let (actors, _) = actors.await.er_test()?;

    assert_eq!(backup.await.er_test()?.er_test()?, 85);
    actors.close_now();
    assert!(!actors.wait_until_closed().await.failed());

    struct IntervalDrop;
    impl Drop for IntervalDrop {
        fn drop(&mut self) {
            panic!("interval drop died");
        }
    }

    let observed = Arc::new(Notify::new());
    let notify = observed.clone();
    let actors = aktor_start(AktorSetup {
        actors: AktorNew {
            name: "Haandboldfuglen".into(),
            kind: AktorKind::TokioThread(AktorStuck::Kill),
            start: aktor::AktorStart::Ready(async || Counter(Rc::new(Cell::new(0)))),
            end: (),
            hooks: AktorHooks {
                intervals: vec![AktorInterval::new(
                    Duration::from_millis(1),
                    async move |counter: &mut Counter| {
                        counter.0.set(85);
                        notify.notify_one();
                        std::future::pending::<()>().await;
                    },
                )],
                before_each: (),
                after_each: (),
            },
            capacity: 32,
        },
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: Duration::from_millis(200),
            stuck: aktor::AktorGroupStuck::KeepRunning,
        },
    });
    let (actors, _) = actors.await.er_test()?;

    observed.notified().await;

    actors.close_now();
    let report = actors.wait_until_closed().await;

    assert!(report.failed(), "{report}");

    #[cfg(feature = "local")]
    {
        let executor = tokio::task::LocalSet::new();

        executor
            .run_until(async {
                let observed = Arc::new(Notify::new());
                let notify = observed.clone();
                let actors = aktor_start(AktorSetup {
                    actors: AktorNew {
                        name: "local interval".into(),
                        kind: AktorKind::TokioLocal(&executor),
                        start: aktor::AktorStart::Ready(async || 0_u32),
                        end: (),
                        hooks: AktorHooks {
                            intervals: vec![AktorInterval::new(
                                Duration::from_millis(1),
                                async move |_: &mut u32| {
                                    notify.notify_one();
                                    std::future::pending::<()>().await;
                                },
                            )],
                            before_each: (),
                            after_each: (),
                        },
                        capacity: 32,
                    },
                    on_close: |_| {},
                    grace: aktor::AktorGrace {
                        duration: Duration::from_millis(200),
                        stuck: aktor::AktorGroupStuck::KeepRunning,
                    },
                });
                let (actors, _) = actors.await.er_test()?;

                observed.notified().await;

                actors.close_now();
                let report = actors.wait_until_closed().await;
                assert!(
                    report.failed() && report.to_string().contains("local interval"),
                    "{report}"
                );

                let interval = IntervalDrop;
                let actors = aktor_start(AktorSetup {
                    actors: AktorNew {
                        name: "local idle interval".into(),
                        kind: AktorKind::TokioLocal(&executor),
                        start: aktor::AktorStart::Ready(async || Counter(Rc::new(Cell::new(0)))),
                        end: (),
                        hooks: AktorHooks {
                            intervals: vec![AktorInterval::new(
                                Duration::from_secs(3600),
                                async move |_: &mut Counter| {
                                    let _keep = &interval;
                                },
                            )],
                            before_each: (),
                            after_each: (),
                        },
                        capacity: 32,
                    },
                    on_close: |_| {},
                    grace: aktor::AktorGrace {
                        duration: Duration::from_secs(5),
                        stuck: aktor::AktorGroupStuck::KeepRunning,
                    },
                });
                let (actors, _) = actors.await.er_test()?;

                let (_input, mut output) = add::latest(&actors);
                actors.close_now();
                let report = actors.wait_until_closed().await;

                assert!(report.failed(), "{report}");

                er_assert_err!(
                    output.next().await.er_test()?,
                    aktor::local::AktorDeliveryError
                );
                assert!(output.next().await.is_none());

                ErTest::Ok(())
            })
            .await?;
    }

    let interval = IntervalDrop;
    let actors = aktor_start(AktorSetup {
        actors: AktorNew {
            name: "idle interval".into(),
            kind: AktorKind::TokioThread(AktorStuck::Kill),
            start: aktor::AktorStart::Ready(async || 0u32),
            end: (),
            hooks: AktorHooks {
                intervals: vec![AktorInterval::new(
                    Duration::from_secs(3600),
                    async move |_: &mut u32| {
                        let _keep = &interval;
                    },
                )],
                before_each: (),
                after_each: (),
            },
            capacity: 32,
        },
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(5),
            stuck: aktor::AktorGroupStuck::KeepRunning,
        },
    });
    let (actors, _) = actors.await.er_test()?;

    actors.close_now();
    let report = actors.wait_until_closed().await;

    assert!(report.failed(), "{report}");

    Ok(())
}

#[aktor]
async fn count_call(
    _: &mut u32,
    gate: Option<(Arc<Notify>, Arc<Notify>)>,
    count: Arc<std::sync::atomic::AtomicUsize>,
) {
    if let Some((entered, release)) = gate {
        entered.notify_one();
        release.notified().await;
    }
    count.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
}

async fn close_interval(waiting: bool) {
    let cleaned = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let performed = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let end = cleaned.clone();
    let actors = aktor_start(AktorSetup {
        actors: (
            AktorNew {
                name: "interval owner".into(),
                kind: AktorKind::TokioThread(AktorStuck::Kill),
                start: aktor::AktorStart::Ready(async || 0_u32),
                end: async move |_: u32| {
                    end.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                },
                hooks: AktorHooks {
                    intervals: vec![AktorInterval::new(
                        Duration::from_secs(1),
                        async |value: &mut u32| {
                            *value += 1;
                        },
                    )],
                    before_each: (),
                    after_each: (),
                },
                capacity: 1,
            },
            AktorNew {
                name: "sibling".into(),
                kind: AktorKind::TokioThread(AktorStuck::Kill),
                start: aktor::AktorStart::Ready(async || 0_u32),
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
    let (actors, _) = actors.await.unwrap();

    tokio::task::yield_now().await;
    tokio::time::pause();

    let awake = tokio::spawn(async {
        loop {
            tokio::task::yield_now().await;
        }
    });

    let entered = Arc::new(Notify::new());
    let gate = Arc::new(Notify::new());

    if waiting {
        let signal = entered.clone();
        let release = gate.clone();
        let count = performed.clone();

        drop(
            count_call(&actors.0, Some((signal, release)), count)
                .send()
                .await,
        );

        entered.notified().await;

        let count = performed.clone();
        let queued = count_call(&actors.0, None, count).send().now_or_never();

        if queued.is_none() {
            gate.notify_one();
        }

        drop(queued.unwrap());
        tokio::time::advance(Duration::from_secs(2)).await;
        tokio::task::yield_now().await;
    }

    actors.close_now();
    let completed = actors.wait_until_closed();

    gate.notify_one();
    completed.await.into_result().unwrap();
    tokio::time::advance(Duration::from_secs(2)).await;
    tokio::task::yield_now().await;
    tokio::time::resume();
    awake.abort();
    actors.close_now();
    assert!(!actors.wait_until_closed().await.failed());
    assert_eq!(cleaned.load(std::sync::atomic::Ordering::Relaxed), 1);
    assert_eq!(
        performed.load(std::sync::atomic::Ordering::Relaxed),
        if waiting { 2 } else { 0 }
    );
}

#[tokio::test]
async fn interval_close() -> ErTest {
    close_interval(false).await;

    Ok(())
}

#[tokio::test]
async fn interval_admission() -> ErTest {
    close_interval(true).await;

    Ok(())
}

#[cfg(feature = "local")]
type IntervalActor<K, I, E, Sig> = AktorNew<u32, aktor::AktorStart<I>, K, E, Sig>;

#[cfg(feature = "local")]
type CounterStart = Result<u32, (core::convert::Infallible, String)>;

#[cfg(feature = "local")]
fn local_interval<Kind, Signature>(
    kind: Kind,
    timed: bool,
    cleaned: Arc<std::sync::atomic::AtomicUsize>,
) -> IntervalActor<
    Kind,
    impl core::ops::AsyncFnOnce() -> CounterStart + 'static,
    impl core::ops::AsyncFnMut(u32) + 'static,
    Signature,
>
where
    Kind: setup::kind::AktorMode<
            Each<u32> = dyn FnMut(&mut u32, operation::Operation),
            Interval<u32> = dyn setup::AktorIntervalLogic<u32>,
        >,
{
    AktorNew {
        name: if timed { "interval owner" } else { "sibling" }.into(),
        kind,
        start: aktor::AktorStart::Try(async || -> CounterStart { Ok(0) }),
        end: async move |_: u32| {
            cleaned.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        },
        hooks: AktorHooks {
            intervals: if timed {
                vec![AktorInterval::new(
                    Duration::from_secs(1),
                    async |value: &mut u32| {
                        *value += 1;
                    },
                )]
            } else {
                vec![]
            },
            before_each: (),
            after_each: (),
        },
        capacity: 1,
    }
}

#[cfg(feature = "local")]
struct IntervalClock;
#[cfg(feature = "local")]
impl local::clock::AktorGroupClock for IntervalClock {
    type Deadline = tokio::time::Instant;

    fn deadline(duration: Duration) -> Self::Deadline {
        tokio::time::Instant::now() + duration
    }

    fn wait(deadline: Self::Deadline) -> message::LocalFuture<'static, ()> {
        Box::pin(tokio::time::sleep_until(deadline))
    }
}

#[cfg(feature = "local")]
type LocalCounter<Clock> = local::Handle<u32, (), Clock>;

#[cfg(feature = "local")]
async fn close_local_interval<Clock, F: Future<Output = AktorShutdownReport>>(
    actors: &(LocalCounter<Clock>, LocalCounter<Clock>),
    close: impl Fn() -> F,
    cleaned: Arc<std::sync::atomic::AtomicUsize>,
    waiting: bool,
) {
    use futures_util::FutureExt;

    tokio::task::yield_now().await;
    tokio::time::pause();

    let awake = tokio::spawn(async {
        loop {
            tokio::task::yield_now().await;
        }
    });

    let entered = Arc::new(Notify::new());
    let gate = Arc::new(Notify::new());
    let performed = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let operation = operation::Operation {
        name: "held",
        caller: std::panic::Location::caller(),
    };

    if waiting {
        let signal = entered.clone();
        let release = gate.clone();
        let count = performed.clone();

        drop(
            local::Request::new(
                &actors.0,
                operation,
                async move |_: &mut u32, ()| {
                    signal.notify_one();
                    release.notified().await;
                    count.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                },
                (),
            )
            .send()
            .await
            .unwrap(),
        );

        entered.notified().await;

        let count = performed.clone();
        let queued = local::Request::new(
            &actors.0,
            operation,
            async move |value: &mut u32, ()| {
                *value += 1;
                count.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            },
            (),
        )
        .send()
        .now_or_never();

        if queued.is_none() {
            gate.notify_one();
        }

        drop(queued.unwrap());
        tokio::time::advance(Duration::from_secs(2)).await;
        tokio::task::yield_now().await;
    }

    let completed = close();

    gate.notify_one();
    completed.await.into_result().unwrap();
    tokio::time::advance(Duration::from_secs(2)).await;
    tokio::task::yield_now().await;
    tokio::time::resume();
    awake.abort();

    let probe = local::Request::new(&actors.0, operation, async |value: &mut u32, ()| *value, ());

    assert!(matches!(
        probe.await,
        Err((aktor::local::AktorDeliveryError, _))
    ));

    assert!(!close().await.failed());
    assert_eq!(cleaned.load(std::sync::atomic::Ordering::Relaxed), 1);
    assert_eq!(
        performed.load(std::sync::atomic::Ordering::Relaxed),
        if waiting { 2 } else { 0 }
    );
}

#[cfg(feature = "local")]
#[tokio::test]
async fn local_close() -> ErTest {
    let executor = Rc::new(tokio::task::LocalSet::new());

    executor
        .run_until(async {
            for driven in [false, true] {
                for waiting in [false, true] {
                    let cleaned = Arc::new(std::sync::atomic::AtomicUsize::new(0));
                    let sibling = Arc::new(std::sync::atomic::AtomicUsize::new(0));

                    if driven {
                        let make_kind = || {
                            let executor = executor.clone();

                            AktorKind::Local::<IntervalClock, _, _>(move |future| {
                                executor.spawn_local(future);
                                Ok::<(), ((), String)>(())
                            })
                        };

                        let actors = aktor_start(AktorSetup {
                            actors: (
                                local_interval(make_kind(), true, cleaned.clone()),
                                local_interval(make_kind(), false, sibling),
                            ),
                            on_close: |_| {},
                            grace: Duration::from_secs(5),
                        });
                        let (actors, _) = actors.await.er_test()?;

                        close_local_interval(
                            &actors,
                            || {
                                actors.close_now();
                                actors.wait_until_closed()
                            },
                            cleaned,
                            waiting,
                        )
                        .await;
                    } else {
                        let actors = aktor_start(AktorSetup {
                            actors: (
                                local_interval(
                                    AktorKind::TokioLocal(&executor),
                                    true,
                                    cleaned.clone(),
                                ),
                                local_interval(AktorKind::TokioLocal(&executor), false, sibling),
                            ),
                            on_close: |_| {},
                            grace: aktor::AktorGrace {
                                duration: Duration::from_secs(5),
                                stuck: aktor::AktorGroupStuck::KeepRunning,
                            },
                        });
                        let (actors, _) = actors.await.er_test()?;

                        close_local_interval(
                            &actors,
                            || {
                                actors.close_now();
                                actors.wait_until_closed()
                            },
                            cleaned,
                            waiting,
                        )
                        .await;
                    }
                }
            }

            ErTest::Ok(())
        })
        .await?;

    Ok(())
}

#[tokio::test]
async fn zero_interval() -> ErTest {
    let result = aktor_start(AktorSetup {
        actors: AktorNew {
            name: "invalid interval".into(),
            kind: AktorKind::TokioThread(AktorStuck::Kill),
            capacity: 1,
            start: AktorStart::Ready(async || 0_u32),
            end: (),
            hooks: AktorHooks {
                intervals: vec![AktorInterval::new(Duration::ZERO, async |_: &mut u32| {})],
                before_each: (),
                after_each: (),
            },
        },
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(1),
            stuck: AktorGroupStuck::KeepRunning,
        },
    })
    .await;
    let (_, report) = er_assert_err!(result);
    assert!(report.contains("ZeroInterval"), "{report}");
    Ok(())
}
