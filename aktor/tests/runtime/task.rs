use aktor::*;
use core::future::IntoFuture;
use core::{future::Future, pin::Pin};
use er::*;
use futures_util::FutureExt;
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::{Notify, oneshot};

struct Counter(std::cell::RefCell<u32>);

#[aktor]
async fn task_add(counter: &mut Counter, by: u32) -> Result<u32, &'static str> {
    if by == 0 {
        return Err("give me something");
    }

    *counter.0.get_mut() += by;
    Ok(*counter.0.get_mut())
}

#[aktor]
async fn task_nested<T: Into<u32>>(counter: &mut Counter, by: T) -> Result<u32, &'static str> {
    task_add(counter, by.into()).await
}

#[aktor]
async fn task_indices(counter: &mut Counter) -> impl Iterator<Item = u32> + Send {
    0..*counter.0.get_mut()
}

#[aktor]
async fn task_wait(counter: &mut Counter, entered: Arc<Notify>, release: Arc<Notify>) -> u32 {
    *counter.0.get_mut() += 1;
    entered.notify_one();
    release.notified().await;
    *counter.0.get_mut()
}

#[aktor(latest)]
async fn task_echo<T: 'static>(_: &mut Counter, value: T) -> T {
    value
}

#[aktor(latest)]
async fn task_echo_fixed(counter: &mut Counter, value: u32) -> u32 {
    task_echo(counter, value).await
}

#[test]
fn cancelled_before_first_poll() -> ErTest {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .er_test()?;
    let (closed, closing) = std::sync::mpsc::channel();

    let started = {
        let _runtime = runtime.enter();
        aktor_start(AktorSetup {
            actors: AktorNew {
                name: "never polled".into(),
                kind: AktorKind::TokioTask {
                    stuck: AktorStuck::Kill,
                    runtime: tokio::runtime::Handle::current(),
                },
                start: AktorStart::Ready(async || ()),
                end: (),
                hooks: AktorHooks::NONE,
                capacity: 32,
            },
            on_close: move |_| {
                closed.send(()).unwrap();
            },
            grace: aktor::AktorGrace {
                duration: Duration::from_millis(100),
                stuck: AktorGroupStuck::KeepRunning,
            },
        })
    };
    drop(runtime);

    let (failure, _) = er_assert_err!(aktor::executor::block_on(started));
    assert_eq!(
        closing.try_recv(),
        Err(std::sync::mpsc::TryRecvError::Disconnected)
    );
    assert!(matches!(failure, AktorStartError::Failed));

    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn cooperative() -> ErTest {
    let actors = aktor_start(AktorSetup {
        actors: AktorNew {
            name: "task admission".into(),
            kind: AktorKind::TokioTask {
                stuck: AktorStuck::Kill,
                runtime: tokio::runtime::Handle::current(),
            },
            start: AktorStart::Ready(async || Counter(std::cell::RefCell::new(0))),
            end: (),
            hooks: AktorHooks::NONE,
            capacity: 1024,
        },
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(5),
            stuck: AktorGroupStuck::KeepRunning,
        },
    });
    let (actors, _) = actors.await.er_test()?;

    let sent = std::cell::Cell::new(0);
    let producer = async {
        for _ in 0..1024 {
            drop(task_add(&actors, 1).send().await);
            sent.set(sent.get() + 1);
        }
    };

    let (_, observed) = tokio::join!(biased; producer, async { sent.get() });

    assert_eq!(task_add(&actors, 1).await, Ok(1025));

    actors.close_now();
    let report = actors.wait_until_closed().await;

    assert!(!report.failed(), "{report}");
    assert!(observed < 1024, "submission monopolised the executor");

    Ok(())
}

#[tokio::test]
async fn returned_lease() -> ErTest {
    type Lease = AktorTaskState<Counter>;
    type Exchange = (oneshot::Sender<Lease>, oneshot::Receiver<Lease>);

    async fn exchange(lease: Lease, (send, receive): Exchange) -> (Lease, ()) {
        assert!(send.send(lease).is_ok());
        (receive.await.unwrap(), ())
    }

    let hooks = Arc::new(Mutex::new(Vec::new()));
    let counter = |name: &str, value| AktorNew {
        name: name.into(),
        kind: AktorKind::TokioTask {
            stuck: AktorStuck::Kill,
            runtime: tokio::runtime::Handle::current(),
        },
        start: AktorStart::Ready(async move || Counter(std::cell::RefCell::new(value))),
        end: (),
        hooks: AktorHooks {
            after_each: {
                let hooks = hooks.clone();
                move |state: &mut Counter, operation: operation::Operation| {
                    hooks
                        .lock()
                        .unwrap()
                        .push((operation.name, *state.0.get_mut()));
                }
            },
            before_each: (),
            intervals: Vec::new(),
        },
        capacity: 1,
    };
    let actors = aktor_start(AktorSetup {
        actors: (counter("first", 0), counter("second", 10)),
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(5),
            stuck: AktorGroupStuck::KeepRunning,
        },
    });
    let (actors, _) = actors.await.er_test()?;

    let (first, second) = (&actors.0, &actors.1);
    let (send_first, from_first) = oneshot::channel();
    let (send_second, from_second) = oneshot::channel();
    let operation = operation::Operation {
        name: "exchange",
        caller: core::panic::Location::caller(),
    };

    tokio::join!(
        task::AktorTaskRequest::new(first, operation, (send_first, from_second), exchange),
        task::AktorTaskRequest::new(second, operation, (send_second, from_first), exchange),
    );
    assert!(hooks.lock().unwrap().is_empty());

    assert_eq!(
        tokio::join!(task_add(first, 1), task_add(second, 1)),
        (Ok(1), Ok(11))
    );

    actors.close_now();
    assert!(!actors.wait_until_closed().await.failed());

    Ok(())
}

#[tokio::test]
async fn shutdown_with_detached_lease() -> ErTest {
    async fn detach(
        lease: AktorTaskState<Counter>,
        sent: oneshot::Sender<AktorTaskState<Counter>>,
    ) -> (AktorTaskState<Counter>, ()) {
        assert!(sent.send(lease).is_ok());
        core::future::pending().await
    }

    let actors = aktor_start(AktorSetup {
        actors: AktorNew {
            name: "detached lease".into(),
            kind: AktorKind::TokioTask {
                stuck: AktorStuck::Kill,
                runtime: tokio::runtime::Handle::current(),
            },
            start: AktorStart::Ready(async || Counter(std::cell::RefCell::new(0))),
            end: (),
            hooks: AktorHooks::NONE,
            capacity: 1,
        },
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: Duration::from_millis(50),
            stuck: AktorGroupStuck::KeepRunning,
        },
    });
    let (actors, _) = actors.await.er_test()?;
    let handle = actors.clone();
    let (sent, received) = oneshot::channel();
    let operation = operation::Operation {
        name: "detach",
        caller: core::panic::Location::caller(),
    };
    task::AktorTaskRequest::new(&handle, operation, sent, detach)
        .cast()
        .await;
    let lease = received.await.er_test()?;

    actors.close_now();
    let stopping = actors.wait_until_closed();
    assert!(actors.wait_until_closed().now_or_never().is_none());

    drop(lease);
    let report = tokio::time::timeout(Duration::from_secs(2), stopping)
        .await
        .expect("owner stalled trying to recover its state");
    assert!(report.failed(), "{report}");

    Ok(())
}

#[test]
fn end_without_tokio_time() -> ErTest {
    tokio::runtime::Builder::new_current_thread()
        .build()?
        .block_on(async {
            let (ended, cleanup) = oneshot::channel();
            let (app, _) = aktor_start(AktorSetup {
                actors: AktorNew {
                    name: "no time driver".into(),
                    kind: AktorKind::TokioTask {
                        stuck: AktorStuck::Kill,
                        runtime: tokio::runtime::Handle::current(),
                    },
                    start: AktorStart::Ready(async || Counter(std::cell::RefCell::new(0))),
                    end: move |_: Counter| ended.send(()).unwrap(),
                    hooks: AktorHooks::NONE,
                    capacity: 1,
                },
                on_close: |_| {},
                grace: AktorGrace {
                    duration: Duration::from_secs(1),
                    stuck: AktorGroupStuck::KeepRunning,
                },
            })
            .await
            .er_test()?;

            let entered = Arc::new(Notify::new());
            let release = Arc::new(Notify::new());
            let mut reply = task_wait(&app, entered.clone(), release.clone())
                .send()
                .await;
            entered.notified().await;

            let duration = Duration::from_millis(20);
            let start = std::time::Instant::now();
            let error = reply.timeout(duration).await.unwrap_err();
            assert!(start.elapsed() >= error.duration);

            release.notify_one();
            app.close_now();
            app.wait_until_closed().await.into_result().er_test()?;
            cleanup.await?;
            Ok(())
        })
}

#[tokio::test(start_paused = true)]
async fn paused_end_grace() -> ErTest {
    let actors = aktor_start(AktorSetup {
        actors: AktorNew {
            name: "pending cleanup".into(),
            kind: AktorKind::TokioTask {
                stuck: AktorStuck::Kill,
                runtime: tokio::runtime::Handle::current(),
            },
            start: AktorStart::Ready(async || ()),
            end: async |()| core::future::pending::<()>().await,
            hooks: AktorHooks::NONE,
            capacity: 1,
        },
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(30),
            stuck: AktorGroupStuck::KeepRunning,
        },
    });
    let (actors, _) = actors.await.er_test()?;

    let start = tokio::time::Instant::now();
    actors.close_now();
    let report = actors.wait_until_closed().await;
    assert!(report.failed());
    assert!(start.elapsed() >= Duration::from_secs(29));
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn lease_recovery_and_end_share_grace() -> ErTest {
    async fn detach(
        lease: AktorTaskState<()>,
        (sent, cancelled): (oneshot::Sender<AktorTaskState<()>>, Arc<Notify>),
    ) -> (AktorTaskState<()>, ()) {
        struct OnDrop(Arc<Notify>);
        impl Drop for OnDrop {
            fn drop(&mut self) {
                self.0.notify_one();
            }
        }

        let _cancelled = OnDrop(cancelled);
        assert!(sent.send(lease).is_ok());
        core::future::pending().await
    }

    use futures_util::FutureExt;
    let cancelled = Arc::new(Notify::new());
    let entering_end = Arc::new(Notify::new());
    let entered_end = entering_end.clone();
    let actors = aktor_start(AktorSetup {
        actors: AktorNew {
            name: "cleanup grace".into(),
            kind: AktorKind::TokioTask {
                stuck: AktorStuck::Kill,
                runtime: tokio::runtime::Handle::current(),
            },
            start: AktorStart::Ready(async || ()),
            end: async move |()| {
                entering_end.notify_one();
                tokio::time::sleep(Duration::from_secs(7)).await;
            },
            hooks: AktorHooks::NONE,
            capacity: 1,
        },
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: Duration::from_millis(40),
            stuck: AktorGroupStuck::KeepRunning,
        },
    });
    let (actors, _) = actors.await.er_test()?;
    let (sent, received) = oneshot::channel();
    let operation = operation::Operation {
        name: "detach until cleanup",
        caller: core::panic::Location::caller(),
    };
    task::AktorTaskRequest::new(&actors, operation, (sent, cancelled.clone()), detach)
        .cast()
        .await;
    let lease = received.await.er_test()?;

    let closing = actors.wait_until_closed();
    actors.close_now();
    cancelled.notified().await;
    drop(lease);
    actors.close_now();
    let report = actors.wait_until_closed().await;

    assert!(entered_end.notified().now_or_never().is_none());
    assert_eq!(closing.await.to_string(), report.to_string());

    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn calls() -> ErTest {
    let log = Arc::new(Mutex::new(Vec::new()));
    let before = log.clone();
    let after = log.clone();
    let end = log.clone();
    let actors = aktor_start(AktorSetup {
        actors: AktorNew {
            name: "counter task".into(),
            kind: AktorKind::TokioTask {
                stuck: AktorStuck::Kill,
                runtime: tokio::runtime::Handle::current(),
            },
            start: AktorStart::Ready(async || Counter(std::cell::RefCell::new(0))),
            end: async move |mut counter: Counter| {
                end.lock().unwrap().push(("end", *counter.0.get_mut()));
            },
            hooks: AktorHooks {
                intervals: vec![],
                before_each: move |counter: &mut Counter, _: operation::Operation| {
                    before
                        .lock()
                        .unwrap()
                        .push(("before", *counter.0.get_mut()));
                },
                after_each: move |counter: &mut Counter, _: operation::Operation| {
                    after.lock().unwrap().push(("after", *counter.0.get_mut()));
                },
            },
            capacity: 1,
        },
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(5),
            stuck: AktorGroupStuck::KeepRunning,
        },
    });
    let (actors, _) = actors.await.er_test()?;

    let untouched = task_add(&actors, 100);

    drop(untouched);
    assert_eq!(task_nested(&actors, 2u8).await, Ok(2));
    assert_eq!(task_add(&actors, 0).await, Err("give me something"));
    assert_eq!(
        task_echo(&actors, (85_u32, std::marker::PhantomPinned))
            .await
            .0,
        85
    );
    assert_eq!(task_indices(&actors).await.collect::<Vec<_>>(), [0, 1]);

    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());

    drop(
        task_wait(&actors, entered.clone(), release.clone())
            .send()
            .await,
    );

    entered.notified().await;

    let (input, mut output): (task_echo::Sender<u8>, _) = task_echo(&actors, 1u8).latest();

    input.send(2);
    input.send(3);

    let mut request = task_add(&actors, 2).into_future();

    assert!((&mut request).now_or_never().is_none());

    let next = request.send().await;
    assert!(task_add(&actors, 10).into_future().now_or_never().is_none());
    release.notify_one();
    assert_eq!(next.await, Ok(5));
    assert_eq!(output.next().await, Some(3));

    let (fixed, mut fixed_output) = task_echo_fixed::latest(&actors);

    let fixed: task_echo_fixed::Sender = fixed.stored();
    fixed.send(85);
    assert_eq!(fixed_output.next().await, Some(85));
    drop((fixed, fixed_output));

    let mut delayed = task_wait(&actors, entered.clone(), release.clone())
        .send()
        .await;

    entered.notified().await;
    assert!(delayed.try_take().is_none());
    assert!(matches!(
        delayed.timeout(Duration::from_millis(1)).await,
        Err(AktorTimeoutError { .. })
    ));
    input.send(4);
    input.send(5);

    actors.close_now();
    let shutdown = actors.wait_until_closed();

    tokio::pin!(shutdown);
    assert!(shutdown.as_mut().now_or_never().is_none());
    release.notify_one();

    let report = shutdown.await;

    assert_eq!(delayed.try_take(), Some(6));
    assert_eq!(delayed.try_take(), None);
    assert_eq!(output.next().await, Some(5));
    assert_eq!(output.next().await, None);
    assert!(!report.failed(), "{report}");
    assert_eq!(log.lock().unwrap().last(), Some(&("end", 6)));
    assert!(task_add(&actors, 1).into_future().now_or_never().is_none());

    Ok(())
}

#[tokio::test]
async fn intervals() -> ErTest {
    let tick = Arc::new(Notify::new());
    let ping = tick.clone();
    let actors = aktor_start(AktorSetup {
        actors: AktorNew {
            name: "interval task".into(),
            kind: AktorKind::TokioTask {
                stuck: AktorStuck::Kill,
                runtime: tokio::runtime::Handle::current(),
            },
            start: AktorStart::Ready(async || Counter(std::cell::RefCell::new(0))),
            end: (),
            hooks: AktorHooks {
                intervals: vec![AktorInterval::new(
                    Duration::from_millis(10),
                    move |mut counter: AktorTaskState<Counter>| {
                        let ping = ping.clone();
                        async move {
                            *counter.0.get_mut() += 1;
                            ping.notify_one();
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
            stuck: AktorGroupStuck::KeepRunning,
        },
    });
    let (actors, _) = actors.await.er_test()?;

    tokio::time::timeout(Duration::from_secs(2), tick.notified())
        .await
        .er_test()?;
    assert!(task_add(&actors, 1).await.er_test()? >= 2);

    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            tokio::select! {
                biased;
                _ = tick.notified() => break,
                result = task_add(&actors, 1) => { result.unwrap(); },
            }
        }
    })
    .await
    .er_test()?;

    actors.close_now();
    let report = actors.wait_until_closed().await;

    assert!(!report.failed(), "{report}");

    Ok(())
}

struct PanicPayload;
impl Drop for PanicPayload {
    fn drop(&mut self) {
        panic!("panic payload drop failed");
    }
}

#[aktor]
async fn task_fail(counter: &mut Counter) {
    *counter.0.get_mut() = 7;
    std::panic::panic_any(PanicPayload);
}

#[tokio::test]
async fn cleanup() -> ErTest {
    let cleaned = Arc::new(Mutex::new(None));
    let saved = cleaned.clone();
    let payload = PanicPayload;
    let actors = aktor_start(AktorSetup {
        actors: (
            AktorNew {
                name: "failed task".into(),
                kind: AktorKind::TokioTask {
                    stuck: AktorStuck::Kill,
                    runtime: tokio::runtime::Handle::current(),
                },
                start: AktorStart::Ready(async || Counter(std::cell::RefCell::new(0))),
                end: async move |mut counter: Counter| {
                    *saved.lock().unwrap() = Some(*counter.0.get_mut());
                },
                hooks: AktorHooks::NONE,
                capacity: 32,
            },
            AktorNew {
                name: "hook drop task".into(),
                kind: AktorKind::TokioTask {
                    stuck: AktorStuck::Kill,
                    runtime: tokio::runtime::Handle::current(),
                },
                start: AktorStart::Ready(async || Counter(std::cell::RefCell::new(0))),
                end: (),
                hooks: AktorHooks {
                    intervals: vec![],
                    before_each: move |_: &mut Counter, _: operation::Operation| {
                        std::hint::black_box(&payload);
                    },
                    after_each: (),
                },
                capacity: 32,
            },
        ),
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(5),
            stuck: AktorGroupStuck::KeepRunning,
        },
    });
    let (actors, _) = actors.await.er_test()?;

    let (_input, mut output) = task_echo_fixed::latest(&actors.1);

    assert!(output.next().now_or_never().is_none());

    let reply = task_fail(&actors.0).send().await;
    let report = tokio::time::timeout(Duration::from_secs(2), actors.wait_until_closed())
        .await
        .er_test()?;

    assert_eq!(cleaned.lock().unwrap().take(), Some(7));
    assert!(report.failed(), "{report}");
    assert!(output.next().now_or_never().is_none());

    assert!(report.to_string().contains("hook drop task"));
    assert!(reply.now_or_never().is_none());

    for mode in 0..3 {
        let held = (mode == 2).then(|| PanicPayload);
        let actors = aktor_start(AktorSetup {
            actors: AktorNew {
                name: "cleanup reporting task".into(),
                kind: AktorKind::TokioTask {
                    stuck: AktorStuck::Kill,
                    runtime: tokio::runtime::Handle::current(),
                },
                start: AktorStart::Ready(async || 0_u32),
                end: async move |_: u32| {
                    if mode == 1 {
                        panic!("cleanup sentinel");
                    }

                    if mode == 0 {
                        Err(((), String::from("cleanup sentinel")))
                    } else {
                        Ok(())
                    }
                },
                hooks: AktorHooks {
                    intervals: vec![],
                    before_each: move |_: &mut u32, _| {
                        std::hint::black_box(&held);
                    },
                    after_each: (),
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

        actors.close_now();
        let report = actors.wait_until_closed().await;
        let message = if mode == 2 {
            "panic payload drop failed"
        } else {
            "cleanup sentinel"
        };
        assert_eq!(report.to_string().matches(message).count(), 1, "{report}");
    }

    Ok(())
}

#[cfg(feature = "bevy")]
#[tokio::test]
async fn mixed_cleanup() -> ErTest {
    let pool = bevy_tasks::TaskPoolBuilder::new().num_threads(1).build();

    for bevy_first in [false, true] {
        let ended = Arc::new(Mutex::new(false));
        let end = ended.clone();
        let tokio = AktorNew {
            name: "Tokio counter".into(),
            kind: AktorKind::TokioTask {
                stuck: AktorStuck::Kill,
                runtime: tokio::runtime::Handle::current(),
            },
            start: AktorStart::Ready(async || 0_u32),
            end: (),
            hooks: AktorHooks::NONE,
            capacity: 32,
        };

        let bevy = AktorNew {
            name: "Bevy counter".into(),
            kind: AktorKind::BevyTask(&pool, AktorStuck::Kill),
            start: AktorStart::Ready(async || 0_u32),
            end: async move |_: u32| {
                let mut yielded = false;

                core::future::poll_fn(|cx| {
                    if yielded {
                        std::task::Poll::Ready(())
                    } else {
                        yielded = true;
                        cx.waker().wake_by_ref();
                        std::task::Poll::Pending
                    }
                })
                .await;
                *end.lock().unwrap() = true;
            },
            hooks: AktorHooks::NONE,
            capacity: 32,
        };

        let report = if bevy_first {
            let actors = aktor_start(AktorSetup {
                actors: (bevy, tokio),
                on_close: |_| {},
                grace: aktor::AktorGrace {
                    duration: Duration::from_secs(5),
                    stuck: AktorGroupStuck::KeepRunning,
                },
            });

            let (actors, _) = actors.await.er_test()?;
            actors.close_now();
            actors.wait_until_closed().await
        } else {
            let actors = aktor_start(AktorSetup {
                actors: (tokio, bevy),
                on_close: |_| {},
                grace: aktor::AktorGrace {
                    duration: Duration::from_secs(5),
                    stuck: AktorGroupStuck::KeepRunning,
                },
            });

            let (actors, _) = actors.await.er_test()?;
            actors.close_now();
            actors.wait_until_closed().await
        };

        assert!(!report.failed(), "{report}");
        assert!(*ended.lock().unwrap());
    }

    Ok(())
}

#[tokio::test]
async fn admission_wait() -> ErTest {
    tokio::time::timeout(Duration::from_secs(3), async {
        #[cfg(feature = "bevy")]
        let pool = bevy_tasks::TaskPoolBuilder::new().num_threads(1).build();
        let modes = if cfg!(feature = "bevy") { 2 } else { 1 };

        for mode in 0..modes {
            let setup = AktorNew {
                name: format!("task admission {mode}"),
                kind: AktorKind::TokioTask {
                    stuck: AktorStuck::Kill,
                    runtime: tokio::runtime::Handle::current(),
                },
                start: AktorStart::Ready(async || Counter(std::cell::RefCell::new(0))),
                end: (),
                hooks: AktorHooks::NONE,
                capacity: 1,
            };

            #[cfg(feature = "bevy")]
            let actors = if mode == 1 {
                aktor_start(AktorSetup {
                    actors: AktorNew {
                        name: setup.name,
                        kind: AktorKind::BevyTask(&pool, AktorStuck::Kill),
                        start: setup.start,
                        end: (),
                        hooks: AktorHooks::NONE,
                        capacity: setup.capacity,
                    },
                    on_close: |_| {},
                    grace: aktor::AktorGrace {
                        duration: Duration::from_secs(5),
                        stuck: AktorGroupStuck::KeepRunning,
                    },
                })
            } else {
                aktor_start(AktorSetup {
                    actors: setup,
                    on_close: |_| {},
                    grace: aktor::AktorGrace {
                        duration: Duration::from_secs(5),
                        stuck: AktorGroupStuck::KeepRunning,
                    },
                })
            };

            #[cfg(not(feature = "bevy"))]
            let actors = {
                aktor_start(AktorSetup {
                    actors: setup,
                    on_close: |_| {},
                    grace: aktor::AktorGrace {
                        duration: Duration::from_secs(5),
                        stuck: AktorGroupStuck::KeepRunning,
                    },
                })
            };

            let (actors, _) = actors.await.er_test()?;

            let entered = Arc::new(Notify::new());
            let first_gate = Arc::new(Notify::new());
            let second_gate = Arc::new(Notify::new());
            let first = task_wait(&actors, entered.clone(), first_gate.clone())
                .send()
                .await;

            entered.notified().await;

            let mut second = task_wait(&actors, entered.clone(), second_gate.clone())
                .send()
                .await;
            let mut request = task_add(&actors, 1).into_future();

            assert!((&mut request).now_or_never().is_none());

            assert!((&mut request).now_or_never().is_none());
            first_gate.notify_one();
            entered.notified().await;

            let count = Arc::new(super::support::CountWake::default());
            let waker = std::task::Waker::from(count.clone());

            assert!(
                Pin::new(&mut second)
                    .poll(&mut std::task::Context::from_waker(&waker))
                    .is_pending()
            );
            assert!(second.try_take().is_none());

            let next = request.send().await;

            second_gate.notify_one();

            assert_eq!(first.await, 1);
            assert_eq!(next.await, Ok(3));
            assert!(
                count.0.load(std::sync::atomic::Ordering::Relaxed) > 0,
                "try_take replaced the task reply waker"
            );
            assert_eq!(second.try_take(), Some(2));
            assert_eq!(second.try_take(), None);

            let held = task_wait(&actors, entered.clone(), first_gate.clone())
                .send()
                .await;

            entered.notified().await;

            let queued = task_add(&actors, 1).send().await;
            let mut waiting = task_add(&actors, 1).into_future();
            assert!((&mut waiting).now_or_never().is_none());

            first_gate.notify_one();
            assert_eq!(waiting.await, Ok(6));
            assert_eq!(held.await, 4);
            assert_eq!(queued.await, Ok(5));

            let held = task_wait(&actors, entered.clone(), first_gate.clone())
                .send()
                .await;

            entered.notified().await;

            let queued = task_add(&actors, 1).send().await;
            let mut waiting = task_add(&actors, 1).into_future();

            assert!((&mut waiting).now_or_never().is_none());
            actors.close_now();
            drop(waiting);

            first_gate.notify_one();
            assert_eq!(held.await, 7);
            assert_eq!(queued.await, Ok(8));
            actors.close_now();
            assert!(!actors.wait_until_closed().await.failed());
        }

        ErTest::Ok(())
    })
    .await
    .er_test()??;

    Ok(())
}

#[tokio::test]
async fn close_full_queue() -> ErTest {
    for assigned in [false, true] {
        for mode in 0..4 {
            let entered = Arc::new(Notify::new());
            let release = Arc::new(Notify::new());
            let actors = aktor_start(AktorSetup {
                actors: AktorNew {
                    name: "parked admission".into(),
                    kind: AktorKind::TokioTask {
                        stuck: AktorStuck::Kill,
                        runtime: tokio::runtime::Handle::current(),
                    },
                    start: AktorStart::Ready(async || Counter(std::cell::RefCell::new(0))),
                    end: (),
                    hooks: AktorHooks::NONE,
                    capacity: 1,
                },
                on_close: |_| {},
                grace: aktor::AktorGrace {
                    duration: Duration::from_secs(5),
                    stuck: AktorGroupStuck::KeepRunning,
                },
            });
            let (actors, _) = actors.await.er_test()?;

            let first = task_wait(&actors, entered.clone(), release.clone())
                .send()
                .await;

            entered.notified().await;

            let second = task_wait(&actors, entered.clone(), release.clone())
                .send()
                .await;
            let request = task_add(&actors, 100);
            let mut waiting: Pin<Box<dyn Future<Output = ()> + '_>> = match mode {
                0 => Box::pin(async {
                    request.await.unwrap();
                }),
                1 => Box::pin(async {
                    drop(request.send().await);
                }),
                2 => Box::pin(task_echo(&actors, ()).cast()),
                _ => Box::pin(async {
                    request
                        .timeout(Duration::from_secs(60))
                        .await
                        .unwrap()
                        .unwrap();
                }),
            };

            assert!(waiting.as_mut().now_or_never().is_none());

            if assigned {
                release.notify_one();
                entered.notified().await;
            }

            actors.close_now();

            if !assigned {
                release.notify_one();
                entered.notified().await;
            }

            release.notify_one();

            let report = tokio::time::timeout(Duration::from_secs(1), actors.wait_until_closed())
                .await
                .expect("unadmitted waiter kept shutdown alive");

            assert!(!report.failed(), "{report}");
            assert!(waiting.now_or_never().is_none());
            assert_eq!(first.await, 1);
            assert_eq!(second.await, 2);
        }
    }

    Ok(())
}

#[tokio::test]
async fn consumed() -> ErTest {
    let actors = aktor_start(AktorSetup {
        actors: AktorNew {
            name: "consumed task".into(),
            kind: AktorKind::TokioTask {
                stuck: AktorStuck::Kill,
                runtime: tokio::runtime::Handle::current(),
            },
            start: AktorStart::Ready(async || Counter(std::cell::RefCell::new(0))),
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
    let (actors, _) = actors.await.er_test()?;

    let mut request = task_echo(&actors, ()).into_future();
    (&mut request).await;

    let reused = std::panic::AssertUnwindSafe(async {
        drop(request.send().await);
    })
    .catch_unwind()
    .await;

    assert!(reused.is_err(), "consumed task returned another reply");

    actors.close_now();
    assert!(!actors.wait_until_closed().await.failed());

    Ok(())
}

#[aktor]
async fn task_void(counter: &mut Counter, by: u32) {
    *counter.0.get_mut() += by;
}

#[tokio::test]
async fn send_futures_for_task_calls() -> ErTest {
    let actors = aktor_start(AktorSetup {
        actors: AktorNew {
            name: "sendable task".into(),
            kind: AktorKind::TokioTask {
                stuck: AktorStuck::Kill,
                runtime: tokio::runtime::Handle::current(),
            },
            start: AktorStart::Ready(async || Counter(std::cell::RefCell::new(0))),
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
    let (actors, _) = actors.await.er_test()?;

    let handle = actors.clone();

    tokio::spawn(async move {
        task_void(&handle, 1).cast().await;
        task_add(&handle, 2).send().await.await.unwrap();
        task_add(&handle, 3).await.unwrap();
    })
    .await
    .er_test()?;

    assert_eq!(task_add(&actors, 1).await, Ok(7));
    actors.close_now();
    assert!(!actors.wait_until_closed().await.failed());

    Ok(())
}

#[tokio::test]
async fn admit_and_settle_on_task() -> ErTest {
    let actors = aktor_start(AktorSetup {
        actors: AktorNew {
            name: "task admit settle".into(),
            kind: AktorKind::TokioTask {
                stuck: AktorStuck::Kill,
                runtime: tokio::runtime::Handle::current(),
            },
            start: AktorStart::Ready(async || Counter(std::cell::RefCell::new(0))),
            end: (),
            hooks: AktorHooks::NONE,
            capacity: 4,
        },
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(5),
            stuck: AktorGroupStuck::KeepRunning,
        },
    });
    let (actors, _) = actors.await.er_test()?;

    fn stored(
        handle: &AktorTask<Counter>,
    ) -> task::AktorTaskRequest<Counter, Result<u32, &'static str>> {
        task_add(handle, 3).into_future()
    }

    let send = task_add(&actors.clone(), 2).send();
    let request = stored(&actors.clone());
    tokio::spawn(async move {
        assert_eq!(send.await.await, Ok(2));
        assert_eq!(request.await, Ok(5));
    })
    .await
    .er_test()?;

    let handle = actors.clone();
    actors.close_now();
    assert!(!actors.wait_until_closed().await.failed());
    assert!(
        futures_util::FutureExt::now_or_never(task_add(&handle, 1).send().into_future()).is_none()
    );
    assert!(futures_util::FutureExt::now_or_never(task_add(&handle, 1).into_future()).is_none());

    Ok(())
}

#[aktor]
async fn task_spawn_job(saved: &mut Arc<Mutex<Vec<u32>>>, value: u32) {
    assert!(
        std::panic::catch_unwind(|| aktor_spawn_local(async {}, aktor::AktorJob::FinishBeforeEnd))
            .is_err()
    );
    let mut stopping = aktor_stopping();
    let saved = saved.clone();
    aktor_spawn(
        async move {
            stopping.stopped().await;
            saved.lock().unwrap().push(value);
        },
        aktor::AktorJob::FinishBeforeEnd,
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn spawned_work_on_task() -> ErTest {
    let finished = Arc::new(Mutex::new(Vec::new()));
    let saved = finished.clone();
    let actors = aktor_start(AktorSetup {
        actors: AktorNew {
            name: "task spawned".into(),
            kind: AktorKind::TokioTask {
                stuck: AktorStuck::Kill,
                runtime: tokio::runtime::Handle::current(),
            },
            start: AktorStart::Ready(async move || saved),
            end: (),
            hooks: AktorHooks::NONE,
            capacity: 1,
        },
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(5),
            stuck: AktorGroupStuck::KeepRunning,
        },
    });
    let (actors, _) = actors.await.er_test()?;

    task_spawn_job(&actors, 10).await;
    task_spawn_job(&actors, 20).await;
    actors
        .spawn(async {}, AktorJob::DropAtStop)
        .await
        .er_test()?;

    actors.close_now();
    let report = actors.wait_until_closed().await;
    assert!(!report.failed(), "{report}");
    let mut finished = finished.lock().unwrap();
    finished.sort_unstable();
    assert_eq!(*finished, vec![10, 20]);

    Ok(())
}

#[aktor]
async fn task_retire_self(
    counter: &mut Counter,
    entered: Arc<Notify>,
    release: Arc<Notify>,
) -> Result<u32, u32> {
    *counter.0.get_mut() += 1;
    entered.notify_one();
    release.notified().await;
    aktor::aktor_retire();
    Err(85)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retire() -> ErTest {
    let ended = Arc::new(Mutex::new(Vec::new()));
    let first_end = ended.clone();
    let second_end = ended.clone();
    let actors = aktor_start(AktorSetup {
        actors: (
            AktorNew {
                name: "first".into(),
                kind: AktorKind::TokioTask {
                    stuck: AktorStuck::Kill,
                    runtime: tokio::runtime::Handle::current(),
                },
                start: AktorStart::Ready(async || Counter(std::cell::RefCell::new(0))),
                end: async move |_: Counter| {
                    first_end.lock().unwrap().push("first");
                },
                hooks: AktorHooks::NONE,
                capacity: 32,
            },
            AktorNew {
                name: "second".into(),
                kind: AktorKind::TokioTask {
                    stuck: AktorStuck::Kill,
                    runtime: tokio::runtime::Handle::current(),
                },
                start: AktorStart::Ready(async || Counter(std::cell::RefCell::new(0))),
                end: async move |_: Counter| {
                    second_end.lock().unwrap().push("second");
                },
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
    let (actors, _) = actors.await.er_test()?;

    let first = &actors.0;

    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let retiring = task_retire_self(first, entered.clone(), release.clone())
        .send()
        .await;
    entered.notified().await;

    let queued = task_add(first, 1).send().await;
    release.notify_one();

    assert_eq!(retiring.await, Err(85));
    assert!(futures_util::FutureExt::now_or_never(queued).is_none());
    assert!(
        futures_util::FutureExt::now_or_never(task_add(first, 1).send().into_future()).is_none()
    );

    let report = actors.wait_until_closed().await;
    assert!(!report.failed(), "{report}");

    assert_eq!(ended.lock().unwrap().len(), 2);

    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn spawned_work_can_retire_task_actor() -> ErTest {
    let (trigger, wait_trigger) = oneshot::channel::<()>();
    let (done, mut finished) = oneshot::channel();
    let stopped_flag = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let stopped_out = stopped_flag.clone();

    let started = aktor_start(AktorSetup {
        actors: AktorNew {
            name: "task loop".into(),
            kind: AktorKind::TokioTask {
                stuck: AktorStuck::Kill,
                runtime: tokio::runtime::Handle::current(),
            },
            start: AktorStart::Ready(async move || {
                let mut stopping = aktor_stopping();
                aktor_spawn(
                    async move {
                        stopping.stopped().await;
                        stopped_flag.store(true, std::sync::atomic::Ordering::Release);
                    },
                    aktor::AktorJob::FinishBeforeEnd,
                );
                aktor_spawn(
                    async move {
                        wait_trigger.await.unwrap();
                        aktor_retire();
                        tokio::task::yield_now().await;
                        done.send(()).unwrap();
                    },
                    aktor::AktorJob::FinishBeforeEnd,
                );
            }),
            end: move |()| finished.try_recv().unwrap(),
            hooks: AktorHooks::NONE,
            capacity: 32,
        },
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(5),
            stuck: AktorGroupStuck::KeepRunning,
        },
    });
    let (started, _) = started.await.er_test()?;

    trigger.send(()).er_test()?;
    let report = tokio::time::timeout(Duration::from_secs(2), started.wait_until_closed())
        .await
        .expect("aktor_retire did not stop the task actor");
    assert!(!report.failed(), "{report}");
    assert!(stopped_out.load(std::sync::atomic::Ordering::Acquire));

    Ok(())
}
