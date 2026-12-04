use er::*;
#[cfg(feature = "local")]
mod drivers;
mod intervals;
#[cfg(any(feature = "local", feature = "std_thread"))]
mod lifecycle;
#[cfg(feature = "local")]
#[path = "../../support/local_group.rs"]
mod manual;
mod panics;
mod startup;

#[cfg(feature = "local")]
use super::support;
use aktor::*;
use futures_util::FutureExt;
use std::{
    cell::Cell,
    rc::Rc,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::Notify;

struct Counter(Rc<Cell<u32>>);

#[test]
fn caller_runtime() -> ErTest {
    let Ok(case) = std::env::var("AKTOR_TEST_CASE") else {
        for case in ["stop", "drop", "live", "task stop", "task runtime exit"] {
            let output = super::support::run_test("setup::caller_runtime", case);
            assert!(
                output.status.success(),
                "{case}: {}",
                String::from_utf8_lossy(&output.stderr)
            );
        }

        return Ok(());
    };

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .er_test()?;
    if case.starts_with("task ") {
        let (entered, running) = tokio::sync::oneshot::channel();
        let (finish, finishing) = tokio::sync::oneshot::channel();
        let (cleaned, cleanup) = tokio::sync::oneshot::channel();
        let actors = aktor_start(AktorSetup {
            actors: AktorNew {
                name: "caller task".into(),
                kind: AktorKind::TokioTask {
                    stuck: AktorStuck::Kill,
                    runtime: runtime.handle().clone(),
                },
                start: AktorStart::Ready(async || ()),
                end: async move |_: ()| {
                    entered.send(()).unwrap();
                    finishing.await.unwrap();
                    tokio::time::sleep(Duration::from_millis(1)).await;
                    cleaned.send(()).unwrap();
                },
                hooks: AktorHooks::NONE,
                capacity: 32,
            },
            on_close: |_| {},
            grace: aktor::AktorGrace {
                duration: Duration::from_secs(1),
                stuck: AktorGroupStuck::KeepRunning,
            },
        });

        let (actors, _) = runtime.block_on(actors).er_test()?;
        let completion = actors.wait_until_closed();
        actors.close_now();
        runtime.block_on(running).er_test()?;

        if case == "task stop" {
            finish.send(()).er_test()?;
            let report = runtime.block_on(completion);

            assert!(!report.failed(), "{report}");
            runtime.block_on(cleanup).er_test()?;
            drop(runtime);
        } else {
            drop(runtime);
            assert!(finish.send(()).is_err());
            assert!(executor::block_on(cleanup).is_err());

            let report = executor::block_on(completion);

            assert!(report.failed(), "{report}");

            assert!(report.to_string().contains("OwnerGone"));
        }

        drop(actors);
        return Ok(());
    }

    let (entered, running) = std::sync::mpsc::channel();
    let (release, released) = tokio::sync::oneshot::channel();
    let (cleaned, cleanup) = std::sync::mpsc::channel();
    let (finish, finishing) = tokio::sync::oneshot::channel();
    let mut finishing = Some(finishing);
    let caller_closed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let interval_closed = caller_closed.clone();
    let (ticked, ticks) = std::sync::mpsc::channel();
    let actors = runtime.block_on(async {
        let actors = aktor_start(AktorSetup {
            actors: AktorNew {
                name: "caller runtime".into(),
                kind: AktorKind::TokioThread(AktorStuck::Kill),
                start: AktorStart::Ready(async || 0usize),
                end: async move |state: usize| {
                    cleaned.send(state).unwrap();
                    finishing.take().unwrap().await.unwrap();
                    tokio::time::sleep(Duration::from_millis(1)).await;
                },
                hooks: AktorHooks {
                    intervals: if case == "live" {
                        vec![AktorInterval::new(
                            Duration::from_millis(1),
                            async move |state: &mut usize| {
                                if interval_closed.load(std::sync::atomic::Ordering::Acquire) {
                                    // The test can finish receiving ticks before the interval stops.
                                    let _ = ticked.send(*state);
                                }
                            },
                        )]
                    } else {
                        Vec::new()
                    },
                    before_each: (),
                    after_each: (),
                },
                capacity: 32,
            },
            on_close: |_| {},
            grace: aktor::AktorGrace {
                duration: Duration::from_secs(1),
                stuck: AktorGroupStuck::KeepRunning,
            },
        });

        let (actors, _) = actors.await.er_test()?;
        ErTest::Ok(actors)
    })?;
    let handle = actors.clone();

    let reply = runtime.block_on(finish_after(&handle, entered, released).send());
    running.recv_timeout(Duration::from_secs(1)).er_test()?;
    drop(reply);

    if case == "stop" {
        actors.close_now();
    }

    drop(runtime);
    caller_closed.store(true, std::sync::atomic::Ordering::Release);
    release.send(()).er_test()?;

    if case == "live" {
        assert_eq!(ticks.recv_timeout(Duration::from_secs(1)).er_test()?, 1);
    }

    actors.close_now();
    let stopped = actors.wait_until_closed();
    assert_eq!(cleanup.recv_timeout(Duration::from_secs(2)).er_test()?, 1);
    finish.send(()).er_test()?;

    let report = executor::block_on(stopped);
    assert!(!report.failed(), "{report}");
    drop(handle);

    Ok(())
}

#[aktor]
async fn finish_after(
    state: &mut usize,
    entered: std::sync::mpsc::Sender<()>,
    released: tokio::sync::oneshot::Receiver<()>,
) {
    entered.send(()).unwrap();
    released.await.unwrap();
    *state += 1;
}

mod aktors {
    pub struct Archive;
}

#[aktor(latest)]
async fn user_count(counter: &u32) -> u32 {
    *counter
}

#[aktor(role = aktors::Archive)]
async fn archive_count<T: From<u32>>(counter: &u32) -> T {
    T::from(*counter)
}

#[cfg(feature = "local")]
#[aktor(latest)]
async fn local_add(counter: &mut Counter, by: u32) -> Result<u32, &'static str> {
    add(counter, by).await
}

#[aktor(latest)]
async fn add(counter: &mut Counter, by: u32) -> Result<u32, &'static str> {
    if by == 0 {
        return Err("give me something");
    }

    let value = counter.0.get() + by;

    counter.0.set(value);
    Ok(value)
}

#[tokio::test]
async fn counter() -> ErTest {
    let log = Arc::new(Mutex::new(Vec::new()));
    let before = log.clone();
    let after = log.clone();
    let end = log.clone();
    let setup = AktorNew {
        name: "BingoManden".into(),
        kind: AktorKind::TokioThread(AktorStuck::Kill),
        start: AktorStart::Ready(async || Counter(Rc::new(Cell::new(0)))),
        end: async move |counter: Counter| {
            end.lock().unwrap().push(("end", counter.0.get()));
        },
        hooks: AktorHooks {
            intervals: vec![],
            before_each: move |counter: &mut Counter, operation: operation::Operation| {
                assert!(operation.name.contains("add"));
                before.lock().unwrap().push(("before", counter.0.get()));
            },
            after_each: move |counter: &mut Counter, _: operation::Operation| {
                after.lock().unwrap().push(("after", counter.0.get()));
            },
        },
        capacity: 32,
    };

    let actors = tokio::spawn(async {
        let actors = aktor_start(AktorSetup {
            actors: setup,
            on_close: |_| {},
            grace: aktor::AktorGrace {
                duration: Duration::from_secs(5),
                stuck: AktorGroupStuck::KeepRunning,
            },
        });

        let (app, _) = actors.await.unwrap();
        app
    })
    .await
    .er_test()?;
    let completion = actors.wait_until_closed();

    assert!(actors.wait_until_closed().now_or_never().is_none());
    assert_eq!(add(&actors, 5).await, Ok(5));
    assert_eq!(add(&actors, 0).await, Err("give me something"));

    let (input, mut output) = add::latest(&actors);

    input.send(3);
    assert_eq!(output.next().await, Some(Ok(8)));

    actors.close_now();
    let report = actors.wait_until_closed().await;

    assert!(!report.failed(), "{report}");
    assert!(!completion.await.failed());
    assert_eq!(
        *log.lock().unwrap(),
        [
            ("before", 0),
            ("after", 5),
            ("before", 5),
            ("after", 5),
            ("before", 5),
            ("after", 8),
            ("end", 8),
        ]
    );

    Ok(())
}

#[tokio::test]
async fn multiple() -> ErTest {
    fn counter(
        name: &str,
        fail: bool,
        opened: Arc<Notify>,
        cleaned: Arc<Notify>,
    ) -> impl AktorDefinition<Aktor<Counter>, std::io::Error> {
        AktorNew {
            name: name.into(),
            kind: AktorKind::TokioThread(AktorStuck::Kill),
            start: AktorStart::Try(async move || {
                if fail {
                    opened.notified().await;
                    Err((std::io::Error::other("no thanks"), "no thanks".into()))
                } else {
                    opened.notify_one();
                    Ok(Counter(Rc::new(Cell::new(0))))
                }
            }),
            end: async move |_: Counter| {
                cleaned.notify_one();
            },
            hooks: AktorHooks::NONE,
            capacity: 32,
        }
    }

    let opened = Arc::new(Notify::new());
    let cleaned = Arc::new(Notify::new());
    let attempt = aktor_start(AktorSetup {
        actors: (
            counter("BingoManden", false, opened.clone(), cleaned.clone()),
            counter("Haandboldfuglen", true, opened, Arc::new(Notify::new())),
        ),
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(5),
            stuck: AktorGroupStuck::KeepRunning,
        },
    });
    let result = attempt.await;

    let (failure, _) = er_assert_err!(result);
    assert!(matches!(
        failure,
        aktor::AktorStartError::Initializer {
            error: AktorBranch::Second(_),
            ..
        }
    ));
    assert!(futures_util::FutureExt::now_or_never(cleaned.notified()).is_some());

    let actors = tokio::spawn(async {
        let actors = aktor_start(AktorSetup {
            actors: (
                AktorNew {
                    name: format!("users-{}", 1),
                    kind: AktorKind::TokioThread(AktorStuck::Kill),
                    start: AktorStart::Ready(async || 1_u32),
                    end: (),
                    hooks: AktorHooks::NONE,
                    capacity: 32,
                },
                aktor::AktorRole {
                    role: aktors::Archive,
                    actor: AktorNew {
                        name: "two".into(),
                        kind: AktorKind::TokioThread(AktorStuck::Kill),
                        start: AktorStart::Ready(async || 85_u32),
                        end: (),
                        hooks: AktorHooks::NONE,
                        capacity: 32,
                    },
                },
            ),
            on_close: |_| {},
            grace: aktor::AktorGrace {
                duration: Duration::from_secs(5),
                stuck: AktorGroupStuck::KeepRunning,
            },
        });

        let (app, _) = actors.await.unwrap();
        app
    })
    .await
    .er_test()?;

    let archive = actors.1.clone();

    assert_eq!(user_count(&actors.0).await, 1);
    assert_eq!(archive_count::<u32, _, _>(&archive).await, 85);

    let (input, mut output) = user_count::latest(&actors.0);

    input.send();
    assert_eq!(output.next().await, Some(1));
    actors.close_now();
    assert!(!actors.wait_until_closed().await.failed());

    Ok(())
}

#[cfg(feature = "std_thread")]
#[test]
fn standard() -> ErTest {
    executor::block_on(async {
        let log = Arc::new(Mutex::new(Vec::new()));
        let before = log.clone();
        let after = log.clone();
        let end = log.clone();
        let owner_thread = Arc::new(Mutex::new(None));
        let started_thread = owner_thread.clone();
        let interval_thread = owner_thread.clone();
        let tick = Arc::new(Notify::new());
        let ping = tick.clone();

        let actors = aktor_start(AktorSetup {
            actors: AktorNew {
                name: "standard counter".into(),
                kind: AktorKind::StdThread(AktorStuck::Kill),
                start: AktorStart::Ready(async move || {
                    assert!(tokio::runtime::Handle::try_current().is_err());
                    *started_thread.lock().unwrap() = Some(std::thread::current().id());
                    Counter(Rc::new(Cell::new(0)))
                }),
                end: async move |counter: Counter| {
                    assert!(tokio::runtime::Handle::try_current().is_err());
                    assert_eq!(
                        *owner_thread.lock().unwrap(),
                        Some(std::thread::current().id())
                    );
                    end.lock().unwrap().push(("end", counter.0.get()));
                },
                hooks: AktorHooks {
                    intervals: vec![AktorInterval::new(
                        Duration::from_millis(10),
                        async move |_: &mut Counter| {
                            assert!(tokio::runtime::Handle::try_current().is_err());
                            assert_eq!(
                                *interval_thread.lock().unwrap(),
                                Some(std::thread::current().id())
                            );
                            ping.notify_one();
                        },
                    )],
                    before_each: move |counter: &mut Counter, _: operation::Operation| {
                        before.lock().unwrap().push(("before", counter.0.get()));
                    },
                    after_each: move |counter: &mut Counter, _: operation::Operation| {
                        after.lock().unwrap().push(("after", counter.0.get()));
                    },
                },
                capacity: 32,
            },
            on_close: |_| {},
            grace: aktor::AktorGrace {
                duration: Duration::from_secs(5),
                stuck: AktorGroupStuck::KeepRunning,
            },
        });
        let (actors, _) = actors.await.er_test()?;

        tokio::select! {
            _ = tick.notified() => {},
            _ = executor::sleep_until(std::time::Instant::now() + Duration::from_secs(2)) => {
                panic!("standard interval did not run");
            },
        }

        assert_eq!(add(&actors, 2).await, Ok(2));
        assert_eq!(add(&actors, 0).await, Err("give me something"));

        let gate = Arc::new(Notify::new());
        let mut reply = held_add(&actors, gate.clone()).send().await;

        use futures_util::FutureExt;
        assert!(reply.timeout(Duration::MAX).now_or_never().is_none());
        assert!(matches!(
            reply.timeout(Duration::from_millis(5)).await,
            Err(AktorTimeoutError { .. })
        ));
        gate.notify_one();
        assert_eq!(reply.await, 3);

        let (input, mut output) = add::latest(&actors);

        input.send(4);
        assert_eq!(output.next().await, Some(Ok(7)));
        input.send(1);

        actors.close_now();
        let report = actors.wait_until_closed().await;

        assert!(!report.failed(), "{report}");
        assert_eq!(output.next().await, Some(Ok(8)));
        assert_eq!(output.next().await, None);
        assert_eq!(log.lock().unwrap().last(), Some(&("end", 8)));
        drop(input);

        ErTest::Ok(())
    })?;

    Ok(())
}

#[aktor]
async fn held_add(counter: &mut Counter, gate: Arc<Notify>) -> u32 {
    counter.0.set(counter.0.get() + 1);
    gate.notified().await;
    counter.0.get()
}

#[tokio::test]
async fn definition_inputs_and_opened() -> ErTest {
    fn first() -> impl AktorDefinition<Aktor<Counter>, std::io::Error, (), u32> {
        AktorNew {
            name: "first".into(),
            kind: AktorKind::TokioThread(AktorStuck::Kill),
            start: AktorStart::TryOpened(async || {
                Ok::<_, (std::io::Error, String)>((Counter(Rc::new(Cell::new(5))), 42_u32))
            }),
            end: (),
            hooks: AktorHooks::NONE,
            capacity: 4,
        }
    }

    fn second() -> impl AktorDefinition<Aktor<u32>, std::io::Error, (Aktor<Counter>,)> {
        AktorNew {
            name: "second".into(),
            kind: AktorKind::TokioThread(AktorStuck::Kill),
            start: AktorStart::Try(async |counter: Aktor<Counter>| {
                let value = add(&counter, 2).await.unwrap();
                Ok::<_, (std::io::Error, String)>(value)
            }),
            end: (),
            hooks: AktorHooks::NONE,
            capacity: 4,
        }
    }

    let (app, (opened, ())) = aktor_start(AktorSetup {
        actors: (first(), second()),
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(5),
            stuck: AktorGroupStuck::KeepRunning,
        },
    })
    .await
    .map_err(|(_, report)| report)
    .er_test()?;

    assert_eq!(opened, 42);
    assert_eq!(add(&app.0, 1).await, Ok(8));
    app.close_now();
    assert!(!app.wait_until_closed().await.failed());
    Ok(())
}
