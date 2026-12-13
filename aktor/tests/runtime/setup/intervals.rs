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
        }
        .hooks(AktorHooks {
            intervals: vec![AktorInterval::new(
                Duration::from_millis(1),
                async move |db: &mut rusqlite::Connection| {
                    let result =
                        (|| {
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
        }),
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(5),
            process: aktor::AktorProcess::KeepRunning,
        },
    });
    let (actors, _) = actors.await.er_test()?;

    assert_eq!(backup.await.er_test()?.er_test()?, 85);
    assert!(!actors.close_now().await.failed());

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
        }
        .hooks(AktorHooks {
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
        }),
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: Duration::from_millis(200),
            process: aktor::AktorProcess::KeepRunning,
        },
    });
    let (actors, _) = actors.await.er_test()?;

    observed.notified().await;

    let report = actors.close_now().await;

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
                        kind: AktorKind::TokioLocal {
                            executor: &executor,
                        },
                        start: aktor::AktorStart::Ready(async || 0_u32),
                        end: (),
                    }
                    .hooks(AktorHooks {
                        intervals: vec![AktorInterval::new(
                            Duration::from_millis(1),
                            async move |_: &mut u32| {
                                notify.notify_one();
                                std::future::pending::<()>().await;
                            },
                        )],
                        before_each: (),
                        after_each: (),
                    }),
                    on_close: |_| {},
                    grace: aktor::AktorGrace {
                        duration: Duration::from_millis(200),
                        process: aktor::AktorProcess::KeepRunning,
                    },
                });
                let (actors, _) = actors.await.er_test()?;

                observed.notified().await;

                let report = actors.close_now().await;
                assert!(
                    report.failed() && report.to_string().contains("local interval"),
                    "{report}"
                );

                let interval = IntervalDrop;
                let actors = aktor_start(AktorSetup {
                    actors: AktorNew {
                        name: "local idle interval".into(),
                        kind: AktorKind::TokioLocal {
                            executor: &executor,
                        },
                        start: aktor::AktorStart::Ready(async || Counter(Rc::new(Cell::new(0)))),
                        end: (),
                    }
                    .hooks(AktorHooks {
                        intervals: vec![AktorInterval::new(
                            Duration::from_secs(3600),
                            async move |_: &mut Counter| {
                                let _keep = &interval;
                            },
                        )],
                        before_each: (),
                        after_each: (),
                    }),
                    on_close: |_| {},
                    grace: aktor::AktorGrace {
                        duration: Duration::from_secs(5),
                        process: aktor::AktorProcess::KeepRunning,
                    },
                });
                let (actors, _) = actors.await.er_test()?;

                let (_input, mut output) = add::latest(&actors);
                let report = actors.close_now().await;

                assert!(report.failed(), "{report}");

                assert!(output.next().now_or_never().is_none());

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
        }
        .hooks(AktorHooks {
            intervals: vec![AktorInterval::new(
                Duration::from_secs(3600),
                async move |_: &mut u32| {
                    let _keep = &interval;
                },
            )],
            before_each: (),
            after_each: (),
        }),
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(5),
            process: aktor::AktorProcess::KeepRunning,
        },
    });
    let (actors, _) = actors.await.er_test()?;

    let report = actors.close_now().await;

    assert!(report.failed(), "{report}");

    Ok(())
}

const EVERY: Duration = Duration::from_secs(60);

#[aktor]
async fn hold_until_close(_: &mut u32, entered: tokio::sync::oneshot::Sender<()>) {
    entered.send(()).unwrap();
    aktor_stopping().stopped().await;
}

#[tokio::test]
async fn interval_close() -> ErTest {
    for waiting in [false, true] {
        let tick = Arc::new(Notify::new());
        let signal = tick.clone();
        let (saved, ticks) = tokio::sync::oneshot::channel();
        let actor = AktorNew {
            name: "interval owner".into(),
            kind: AktorKind::TokioTask {
                stuck: AktorStuck::Kill,
                runtime: tokio::runtime::Handle::current(),
            },
            start: AktorStart::Ready(async || 0_u32),
            end: move |count: u32| saved.send(count).unwrap(),
        }
        .capacity(1)
        .hooks(AktorHooks {
            intervals: vec![AktorInterval::new(
                EVERY,
                move |mut count: AktorTaskState<u32>| {
                    let signal = signal.clone();

                    async move {
                        *count += 1;
                        signal.notify_one();
                    }
                },
            )],
            before_each: (),
            after_each: (),
        });
        let (actors, _) = aktor_start(AktorSetup {
            actors: (actor, crate::support::thread_actor((), 1)),
            on_close: |_| {},
            grace: aktor::AktorGrace {
                duration: Duration::from_secs(5),
                process: AktorProcess::KeepRunning,
            },
        })
        .await
        .er_test()?;

        tokio::time::pause();
        tokio::time::timeout(EVERY * 2, tick.notified()).await?;
        if waiting {
            let (entered, busy) = tokio::sync::oneshot::channel();
            hold_until_close(&actors.0, entered).cast().await;
            tokio::time::timeout(EVERY, busy).await??;
            drop(user_count(&actors.0).send().now_or_never().er_test()?);

            tokio::time::sleep(EVERY + EVERY / 2).await;
        }
        tokio::time::resume();

        actors.close_now().await.into_result().er_test()?;
        assert_eq!(ticks.await?, if waiting { 2 } else { 1 });
    }

    Ok(())
}

#[cfg(feature = "local")]
type IntervalActor<K, I, E, Sig> = AktorConfigured<u32, aktor::AktorStart<I>, K, E, Sig>;

#[cfg(feature = "local")]
type CounterStart = Result<u32, (core::convert::Infallible, String)>;

#[cfg(feature = "local")]
fn local_interval<Kind, Signature>(
    kind: Kind,
    tick: Option<Rc<Notify>>,
    ticks: Rc<Cell<Option<u32>>>,
) -> IntervalActor<
    Kind,
    impl core::ops::AsyncFnOnce() -> CounterStart + 'static,
    impl core::ops::AsyncFnMut(u32) + 'static,
    Signature,
>
where
    Kind: setup::kind::AktorMode<
            Each<u32> = dyn FnMut(&mut u32, AktorOperation),
            Interval<u32> = dyn setup::AktorIntervalLogic<u32>,
        >,
{
    AktorNew {
        name: if tick.is_some() {
            "interval owner"
        } else {
            "sibling"
        }
        .into(),
        kind,
        start: AktorStart::Try(async || -> CounterStart { Ok(0) }),
        end: async move |count: u32| ticks.set(Some(count)),
    }
    .capacity(1)
    .hooks(AktorHooks {
        intervals: if let Some(tick) = tick {
            vec![AktorInterval::new(EVERY, async move |count: &mut u32| {
                *count += 1;
                tick.notify_one();
            })]
        } else {
            vec![]
        },
        before_each: (),
        after_each: (),
    })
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
type LocalCounter<Clock> = AktorLocal<u32, (), Clock>;

#[cfg(feature = "local")]
async fn close_local_interval<Clock: 'static, F: Future<Output = AktorShutdownReport>>(
    actor: &LocalCounter<Clock>,
    close: impl FnOnce() -> F,
    tick: &Notify,
    waiting: bool,
) -> ErTest {
    tokio::time::pause();
    tokio::time::timeout(EVERY * 2, tick.notified()).await?;
    if waiting {
        let (entered, busy) = tokio::sync::oneshot::channel();
        hold_until_close(actor, entered).cast().await;
        tokio::time::timeout(EVERY, busy).await??;
        drop(user_count(actor).send().now_or_never().er_test()?);

        tokio::time::sleep(EVERY + EVERY / 2).await;
    }
    tokio::time::resume();

    close().await.into_result().er_test()
}

#[cfg(feature = "local")]
#[tokio::test]
async fn local_close() -> ErTest {
    let executor = Rc::new(tokio::task::LocalSet::new());

    executor
        .run_until(async {
            for driven in [false, true] {
                for waiting in [false, true] {
                    let tick = Rc::new(Notify::new());
                    let ticks = Rc::new(Cell::new(None));

                    if driven {
                        let spawn = executor.clone();
                        let actors = aktor_start(AktorSetup {
                            actors: (
                                local_interval(
                                    AktorKind::Local::<IntervalClock>(),
                                    Some(tick.clone()),
                                    ticks.clone(),
                                ),
                                local_interval(
                                    AktorKind::Local::<IntervalClock>(),
                                    None,
                                    Rc::default(),
                                ),
                            ),
                            on_close: |_| {},
                            grace: AktorLocalGrace {
                                duration: Duration::from_secs(5),
                                spawn: move |future| {
                                    spawn.spawn_local(future);
                                },
                            },
                        });
                        let (actors, _) = actors.await.er_test()?;

                        close_local_interval(&actors.0, || actors.close_now(), &tick, waiting)
                            .await?;
                    } else {
                        let actors = aktor_start(AktorSetup {
                            actors: (
                                local_interval(
                                    AktorKind::TokioLocal {
                                        executor: &executor,
                                    },
                                    Some(tick.clone()),
                                    ticks.clone(),
                                ),
                                local_interval(
                                    AktorKind::TokioLocal {
                                        executor: &executor,
                                    },
                                    None,
                                    Rc::default(),
                                ),
                            ),
                            on_close: |_| {},
                            grace: aktor::AktorGrace {
                                duration: Duration::from_secs(5),
                                process: aktor::AktorProcess::KeepRunning,
                            },
                        });
                        let (actors, _) = actors.await.er_test()?;

                        close_local_interval(&actors.0, || actors.close_now(), &tick, waiting)
                            .await?;
                    }

                    assert_eq!(ticks.get(), Some(1));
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
            start: AktorStart::Ready(async || 0_u32),
            end: (),
        }
        .hooks(AktorHooks {
            intervals: vec![AktorInterval::new(Duration::ZERO, async |_: &mut u32| {})],
            before_each: (),
            after_each: (),
        }),
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(1),
            process: AktorProcess::KeepRunning,
        },
    })
    .await;
    let (_, report) = er_assert_err!(result);
    assert!(report.contains("ZeroInterval"), "{report}");
    Ok(())
}
