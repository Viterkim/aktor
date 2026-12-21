use super::{Boot, main_setup};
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

    let actor = AktorNew {
        name: "never polled".into(),
        kind: AktorKind::TokioTask {
            stuck: AktorStuck::Kill,
            runtime: runtime.handle().clone(),
        },
        start: AktorStart::Ready(async || ()),
        end: (),
    };

    let mut started = Box::pin(aktor_main(AktorMainSetup {
        start: async |app| app.start(actor, ()).await,
        on_close: move |_| {
            closed.send(()).unwrap();
        },
        grace: aktor::AktorGrace {
            duration: Duration::from_millis(100),
            process: AktorProcess::KeepRunning,
        },
    }));
    {
        let _runtime = runtime.enter();
        assert!(super::support::poll(&mut started).is_pending());
    }
    drop(runtime);

    let (failure, _) = er_assert_err!(aktor::executor::block_on(started));
    assert_eq!(
        closing.try_recv(),
        Err(std::sync::mpsc::TryRecvError::Disconnected)
    );
    assert!(matches!(failure, AktorStartError::Failed));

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
    let counter = |name: &str, value| {
        AktorNew {
            name: name.into(),
            kind: AktorKind::TokioTask {
                stuck: AktorStuck::Kill,
                runtime: tokio::runtime::Handle::current(),
            },
            start: AktorStart::Ready(async move || Counter(std::cell::RefCell::new(value))),
            end: (),
        }
        .hooks(AktorHooks {
            after_each: {
                let hooks = hooks.clone();
                move |state: &mut Counter, operation: AktorOperation| {
                    hooks
                        .lock()
                        .unwrap()
                        .push((operation.name, *state.0.get_mut()));
                }
            },
            before_each: (),
            intervals: Vec::new(),
        })
    };

    let actors = aktor_main(main_setup(Duration::from_secs(5), async |app| -> Boot<_> {
        let first = app.start(counter("first", 0), ()).await;
        let second = app.start(counter("second", 10), ()).await;

        Ok((first, second))
    }))
    .await
    .er_test()?;

    let (first, second) = &*actors;
    let (send_first, from_first) = oneshot::channel();
    let (send_second, from_second) = oneshot::channel();
    let operation = AktorOperation {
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

    actors.close_now().await.into_result().er_test()?;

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

    let actor = AktorNew {
        name: "detached lease".into(),
        kind: AktorKind::TokioTask {
            stuck: AktorStuck::Kill,
            runtime: tokio::runtime::Handle::current(),
        },
        start: AktorStart::Ready(async || Counter(std::cell::RefCell::new(0))),
        end: (),
    };

    let actors = aktor_main(main_setup(Duration::from_millis(50), async |app| {
        app.start(actor, ()).await
    }))
    .await
    .er_test()?;
    let handle = actors.clone();
    let (sent, received) = oneshot::channel();
    let operation = AktorOperation {
        name: "detach",
        caller: core::panic::Location::caller(),
    };
    drop(task::AktorTaskRequest::new(&handle, operation, sent, detach).push());
    let lease = received.await.er_test()?;

    let stopping = actors.close_now();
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
            let actor = AktorNew {
                name: "no time driver".into(),
                kind: AktorKind::TokioTask {
                    stuck: AktorStuck::Kill,
                    runtime: tokio::runtime::Handle::current(),
                },
                start: AktorStart::Ready(async || Counter(std::cell::RefCell::new(0))),
                end: move |_: Counter| ended.send(()).unwrap(),
            };

            let app = aktor_main(main_setup(Duration::from_secs(1), async |app| {
                app.start(actor, ()).await
            }))
            .await
            .er_test()?;

            let entered = Arc::new(Notify::new());
            let release = Arc::new(Notify::new());
            let reply = task_wait(&app, entered.clone(), release.clone()).push();
            entered.notified().await;

            release.notify_one();
            app.close_now().await.into_result().er_test()?;
            reply.await;
            cleanup.await?;
            Ok(())
        })
}

#[tokio::test(start_paused = true)]
async fn paused_end_grace() -> ErTest {
    let actor = AktorNew {
        name: "pending cleanup".into(),
        kind: AktorKind::TokioTask {
            stuck: AktorStuck::Kill,
            runtime: tokio::runtime::Handle::current(),
        },
        start: AktorStart::Ready(async || ()),
        end: async |()| core::future::pending::<()>().await,
    };

    let actors = aktor_main(main_setup(Duration::from_secs(30), async |app| {
        app.start(actor, ()).await
    }))
    .await
    .er_test()?;

    let start = tokio::time::Instant::now();
    let report = actors.close_now().await;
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
    let actor = AktorNew {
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
    };

    let actors = aktor_main(main_setup(Duration::from_millis(40), async |app| {
        app.start(actor, ()).await
    }))
    .await
    .er_test()?;
    let (sent, received) = oneshot::channel();
    let operation = AktorOperation {
        name: "detach until cleanup",
        caller: core::panic::Location::caller(),
    };
    drop(task::AktorTaskRequest::new(&actors, operation, (sent, cancelled.clone()), detach).push());
    let lease = received.await.er_test()?;

    let closing = actors.wait_until_closed();
    actors.close_now();
    cancelled.notified().await;
    drop(lease);
    let report = actors.close_now().await;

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
    let actor = AktorNew {
        name: "counter task".into(),
        kind: AktorKind::TokioTask {
            stuck: AktorStuck::Kill,
            runtime: tokio::runtime::Handle::current(),
        },
        start: AktorStart::Ready(async || Counter(std::cell::RefCell::new(0))),
        end: async move |mut counter: Counter| {
            end.lock().unwrap().push(("end", *counter.0.get_mut()));
        },
    }
    .capacity(1)
    .hooks(AktorHooks {
        intervals: vec![],
        before_each: move |counter: &mut Counter, _: AktorOperation| {
            before
                .lock()
                .unwrap()
                .push(("before", *counter.0.get_mut()));
        },
        after_each: move |counter: &mut Counter, _: AktorOperation| {
            after.lock().unwrap().push(("after", *counter.0.get_mut()));
        },
    });

    let actors = aktor_main(main_setup(Duration::from_secs(5), async |app| {
        app.start(actor, ()).await
    }))
    .await
    .er_test()?;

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

    drop(task_wait(&actors, entered.clone(), release.clone()).push());

    entered.notified().await;

    let (input, mut output): (task_echo::Sender<u8>, _) = task_echo(&actors, 1u8).latest();

    input.send(2);
    input.send(3);

    let mut request = task_add(&actors, 2).into_future();

    assert!((&mut request).now_or_never().is_none());

    assert!(task_add(&actors, 10).into_future().now_or_never().is_none());
    release.notify_one();
    assert_eq!(request.await, Ok(5));
    assert_eq!(output.next().await, Some(3));

    let (fixed, mut fixed_output) = task_echo_fixed::latest(&actors);

    let fixed: task_echo_fixed::Sender = fixed.stored();
    fixed.send(85);
    assert_eq!(fixed_output.next().await, Some(85));
    drop((fixed, fixed_output));

    let mut delayed = task_wait(&actors, entered.clone(), release.clone()).push();

    entered.notified().await;
    assert!(delayed.try_take().is_none());
    input.send(4);
    input.send(5);

    let shutdown = actors.close_now();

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
    let actor = AktorNew {
        name: "interval task".into(),
        kind: AktorKind::TokioTask {
            stuck: AktorStuck::Kill,
            runtime: tokio::runtime::Handle::current(),
        },
        start: AktorStart::Ready(async || Counter(std::cell::RefCell::new(0))),
        end: (),
    }
    .hooks(AktorHooks {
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
    });

    let actors = aktor_main(main_setup(Duration::from_secs(5), async |app| {
        app.start(actor, ()).await
    }))
    .await
    .er_test()?;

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

    let report = actors.close_now().await;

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
    let failed_task = AktorNew {
        name: "failed task".into(),
        kind: AktorKind::TokioTask {
            stuck: AktorStuck::Kill,
            runtime: tokio::runtime::Handle::current(),
        },
        start: AktorStart::Ready(async || Counter(std::cell::RefCell::new(0))),
        end: async move |mut counter: Counter| {
            *saved.lock().unwrap() = Some(*counter.0.get_mut());
        },
    };
    let hook_drop_task = AktorNew {
        name: "hook drop task".into(),
        kind: AktorKind::TokioTask {
            stuck: AktorStuck::Kill,
            runtime: tokio::runtime::Handle::current(),
        },
        start: AktorStart::Ready(async || Counter(std::cell::RefCell::new(0))),
        end: (),
    }
    .hooks(AktorHooks {
        intervals: vec![],
        before_each: move |_: &mut Counter, _: AktorOperation| {
            std::hint::black_box(&payload);
        },
        after_each: (),
    });

    let actors = aktor_main(main_setup(Duration::from_secs(5), async |app| -> Boot<_> {
        let failed_task = app.start(failed_task, ()).await;
        let hook_drop_task = app.start(hook_drop_task, ()).await;

        Ok((failed_task, hook_drop_task))
    }))
    .await
    .er_test()?;

    let (_input, mut output) = task_echo_fixed::latest(&actors.1);

    assert!(output.next().now_or_never().is_none());

    let reply = task_fail(&actors.0).push();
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
        let actor = AktorNew {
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
        }
        .hooks(AktorHooks {
            intervals: vec![],
            before_each: move |_: &mut u32, _| {
                std::hint::black_box(&held);
            },
            after_each: (),
        });

        let actors = aktor_main(main_setup(Duration::from_secs(5), async |app| {
            app.start(actor, ()).await
        }))
        .await
        .er_test()?;

        let report = actors.close_now().await;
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
        };

        let bevy = AktorNew {
            name: "Bevy counter".into(),
            kind: AktorKind::BevyTask {
                stuck: AktorStuck::Kill,
                executor: &pool,
            },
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
        };

        let actors = aktor_main(main_setup(
            Duration::from_secs(5),
            async |app| -> Boot<()> {
                if bevy_first {
                    app.start(bevy, ()).await;
                    app.start(tokio, ()).await;
                } else {
                    app.start(tokio, ()).await;
                    app.start(bevy, ()).await;
                }

                Ok(())
            },
        ))
        .await
        .er_test()?;
        let report = actors.close_now().await;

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
            };

            let actors = aktor_main(main_setup(Duration::from_secs(5), async |app| {
                #[cfg(feature = "bevy")]
                if mode == 1 {
                    let setup = AktorNew {
                        name: setup.name,
                        kind: AktorKind::BevyTask {
                            stuck: AktorStuck::Kill,
                            executor: &pool,
                        },
                        start: setup.start,
                        end: (),
                    };
                    return app.start(setup.capacity(1), ()).await;
                }

                app.start(setup.capacity(1), ()).await
            }))
            .await
            .er_test()?;

            let entered = Arc::new(Notify::new());
            let first_gate = Arc::new(Notify::new());
            let second_gate = Arc::new(Notify::new());
            let first = task_wait(&actors, entered.clone(), first_gate.clone()).push();

            entered.notified().await;

            let mut second = task_wait(&actors, entered.clone(), second_gate.clone()).push();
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

            second_gate.notify_one();

            assert_eq!(first.await, 1);
            assert_eq!(task_add(&actors, 1).await, Ok(3));
            assert!(
                count.0.load(std::sync::atomic::Ordering::Relaxed) > 0,
                "try_take replaced the task reply waker"
            );
            assert_eq!(second.try_take(), Some(2));
            assert_eq!(second.try_take(), None);

            let held = task_wait(&actors, entered.clone(), first_gate.clone()).push();

            entered.notified().await;

            let mut queued = task_add(&actors, 1).into_future();
            assert!((&mut queued).now_or_never().is_none());

            let mut waiting = task_add(&actors, 1).into_future();
            assert!((&mut waiting).now_or_never().is_none());

            first_gate.notify_one();
            assert_eq!(waiting.await, Ok(6));
            assert_eq!(held.await, 4);
            assert_eq!(queued.await, Ok(5));

            let held = task_wait(&actors, entered.clone(), first_gate.clone()).push();

            entered.notified().await;

            let mut queued = task_add(&actors, 1).into_future();
            assert!((&mut queued).now_or_never().is_none());

            let mut waiting = task_add(&actors, 1).into_future();
            assert!((&mut waiting).now_or_never().is_none());
            actors.close_now();
            drop(waiting);

            first_gate.notify_one();
            assert_eq!(held.await, 7);
            assert_eq!(queued.await, Ok(8));
            actors.close_now().await.into_result().er_test()?;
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
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let actor = AktorNew {
            name: "parked admission".into(),
            kind: AktorKind::TokioTask {
                stuck: AktorStuck::Kill,
                runtime: tokio::runtime::Handle::current(),
            },
            start: AktorStart::Ready(async || Counter(std::cell::RefCell::new(0))),
            end: (),
        }
        .capacity(1);

        let actors = aktor_main(main_setup(Duration::from_secs(5), async |app| {
            app.start(actor, ()).await
        }))
        .await
        .er_test()?;

        let first = task_wait(&actors, entered.clone(), release.clone()).push();

        entered.notified().await;

        let mut second = task_wait(&actors, entered.clone(), release.clone()).into_future();
        assert!((&mut second).now_or_never().is_none());

        let mut waiting = task_add(&actors, 100).into_future();
        assert!((&mut waiting).now_or_never().is_none());

        if assigned {
            release.notify_one();
            entered.notified().await;
        }

        let closing = actors.close_now();

        if !assigned {
            release.notify_one();
            entered.notified().await;
        }

        release.notify_one();

        let report = tokio::time::timeout(Duration::from_secs(1), closing)
            .await
            .expect("unadmitted waiter kept shutdown alive");

        assert!(!report.failed(), "{report}");
        assert!(waiting.now_or_never().is_none());
        assert_eq!(first.await, 1);
        assert_eq!(second.await, 2);
    }

    Ok(())
}

#[aktor]
async fn task_void(counter: &mut Counter, by: u32) {
    *counter.0.get_mut() += by;
}

#[tokio::test]
async fn send_futures_for_task_calls() -> ErTest {
    let actor = AktorNew {
        name: "sendable task".into(),
        kind: AktorKind::TokioTask {
            stuck: AktorStuck::Kill,
            runtime: tokio::runtime::Handle::current(),
        },
        start: AktorStart::Ready(async || Counter(std::cell::RefCell::new(0))),
        end: (),
    };

    let actors = aktor_main(main_setup(Duration::from_secs(5), async |app| {
        app.start(actor, ()).await
    }))
    .await
    .er_test()?;

    let handle = actors.clone();

    tokio::spawn(async move {
        task_void(&handle, 1).await;
        task_add(&handle, 2).push().await.unwrap();
        task_add(&handle, 3).await.unwrap();
    })
    .await
    .er_test()?;

    assert_eq!(task_add(&actors, 1).await, Ok(7));
    actors.close_now().await.into_result().er_test()?;

    Ok(())
}

#[tokio::test]
async fn admit_and_settle_on_task() -> ErTest {
    let actor = AktorNew {
        name: "task admit settle".into(),
        kind: AktorKind::TokioTask {
            stuck: AktorStuck::Kill,
            runtime: tokio::runtime::Handle::current(),
        },
        start: AktorStart::Ready(async || Counter(std::cell::RefCell::new(0))),
        end: (),
    };

    let actors = aktor_main(main_setup(Duration::from_secs(5), async |app| {
        app.start(actor, ()).await
    }))
    .await
    .er_test()?;

    fn stored(
        handle: &AktorTask<Counter>,
    ) -> task::AktorTaskRequest<Counter, Result<u32, &'static str>> {
        task_add(handle, 3).into_future()
    }

    let reply = task_add(&actors.clone(), 2).push();
    let request = stored(&actors.clone());
    tokio::spawn(async move {
        assert_eq!(reply.await, Ok(2));
        assert_eq!(request.await, Ok(5));
    })
    .await
    .er_test()?;

    let handle = actors.clone();
    actors.close_now().await.into_result().er_test()?;
    assert!(futures_util::FutureExt::now_or_never(task_add(&handle, 1).into_future()).is_none());

    Ok(())
}

#[aktor]
async fn task_spawn_job(saved: &mut Arc<Mutex<Vec<u32>>>, value: u32) {
    assert!(
        std::panic::catch_unwind(|| aktor_spawn_local(async {}, aktor::AktorJob::FinishBeforeEnd))
            .is_err()
    );
    let stopping = aktor_stopping();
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
    let actor = AktorNew {
        name: "task spawned".into(),
        kind: AktorKind::TokioTask {
            stuck: AktorStuck::Kill,
            runtime: tokio::runtime::Handle::current(),
        },
        start: AktorStart::Ready(async move || saved),
        end: (),
    };

    let actors = aktor_main(main_setup(Duration::from_secs(5), async |app| {
        app.start(actor, ()).await
    }))
    .await
    .er_test()?;

    task_spawn_job(&actors, 10).await;
    task_spawn_job(&actors, 20).await;
    actors
        .spawn(async {}, AktorJob::DropAtStop)
        .await
        .er_test()?;

    let report = actors.close_now().await;
    assert!(!report.failed(), "{report}");
    let mut finished = finished.lock().unwrap();
    finished.sort_unstable();
    assert_eq!(*finished, vec![10, 20]);

    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn spawned_work_sees_close() -> ErTest {
    let (trigger, wait_trigger) = oneshot::channel::<()>();
    let (done, mut finished) = oneshot::channel();
    let stopped_flag = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let stopped_out = stopped_flag.clone();

    let actor = AktorNew {
        name: "task loop".into(),
        kind: AktorKind::TokioTask {
            stuck: AktorStuck::Kill,
            runtime: tokio::runtime::Handle::current(),
        },
        start: AktorStart::Ready(async move || {
            let stopping = aktor_stopping();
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
                    tokio::task::yield_now().await;
                    done.send(()).unwrap();
                },
                aktor::AktorJob::FinishBeforeEnd,
            );
        }),
        end: move |()| finished.try_recv().unwrap(),
    };

    let started = aktor_main(main_setup(Duration::from_secs(5), async |app| {
        app.start(actor, ()).await
    }))
    .await
    .er_test()?;

    let closing = started.close_now();
    trigger.send(()).er_test()?;
    let report = tokio::time::timeout(Duration::from_secs(2), closing)
        .await
        .expect("close_now did not stop the task actor");
    assert!(!report.failed(), "{report}");
    assert!(stopped_out.load(std::sync::atomic::Ordering::Acquire));

    Ok(())
}
