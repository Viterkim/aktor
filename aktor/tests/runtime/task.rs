use super::main_setup;
use aktor::*;
use er::*;
use futures_util::FutureExt;
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::{Notify, oneshot};

struct Counter(std::cell::RefCell<u32>);

#[aktor]
async fn task_add(counter: &mut Counter, by: u32) -> u32 {
    *counter.0.get_mut() += by;
    *counter.0.get_mut()
}

#[aktor]
async fn task_wait(counter: &mut Counter, entered: Arc<Notify>, release: Arc<Notify>) -> u32 {
    *counter.0.get_mut() += 1;
    entered.notify_one();
    release.notified().await;
    *counter.0.get_mut()
}

#[aktor]
async fn task_echo(_: &mut Counter, value: u32) -> u32 {
    value
}

type Lease<S> = AktorOnTaskState<S>;

fn lost_lease<S: Send + 'static>() -> (
    AktorHooks<S, AktorKind::TokioTask>,
    oneshot::Receiver<Lease<S>>,
    Arc<Notify>,
) {
    struct OnDrop(Arc<Notify>);
    impl Drop for OnDrop {
        fn drop(&mut self) {
            self.0.notify_one();
        }
    }

    let (sent, lease) = oneshot::channel();
    let cancelled = Arc::new(Notify::new());
    let mut given = Some((sent, OnDrop(cancelled.clone())));

    let interval = AktorInterval::new(Duration::from_millis(1), move |lease: Lease<S>| {
        let given = given.take();
        async move {
            let Some((sent, _cancelled)) = given else {
                return;
            };
            assert!(sent.send(lease).is_ok());
            core::future::pending().await
        }
    });
    let hooks = AktorHooks {
        intervals: vec![interval],
        ..AktorHooks::NONE
    };
    (hooks, lease, cancelled)
}

#[test]
fn cancelled_before_first_poll() -> ErTest {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .er_test()?;

    let actor = AktorNew {
        name: "never polled".into(),
        kind: AktorKind::TokioTask {
            stuck: AktorStuck::Cancel,
            runtime: runtime.handle().clone(),
        },
        start: AktorStart::Ready(async || ()),
        end: (),
    };

    let mut started = Box::pin(aktor_main(main_setup(
        Duration::from_millis(100),
        async |app| app.start(actor, ()).await,
    )));
    {
        let _runtime = runtime.enter();
        assert!(super::support::poll(&mut started).is_pending());
    }
    drop(runtime);

    let (failure, _) = er_assert_err!(aktor::aktor_block_on(started));
    assert!(matches!(failure, AktorStartError::Crashed));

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
                    stuck: AktorStuck::Cancel,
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

            app.close_now().await.er_test()?;
            cleanup.await?;
            Ok(())
        })
}

#[tokio::test(start_paused = true)]
async fn paused_end_grace() -> ErTest {
    let actor = AktorNew {
        name: "pending cleanup".into(),
        kind: AktorKind::TokioTask {
            stuck: AktorStuck::Cancel,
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
    drop(actors.close_now().await);
    assert!(start.elapsed() >= Duration::from_secs(29));
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn end_after_the_lease_comes_back() -> ErTest {
    struct Lasted(tokio::time::Instant, Arc<Mutex<Duration>>);
    impl Drop for Lasted {
        fn drop(&mut self) {
            *self.1.lock().unwrap() = self.0.elapsed();
        }
    }

    let (hooks, received, cancelled) = lost_lease();
    let end_took = Arc::new(Mutex::new(Duration::ZERO));
    let took = end_took.clone();
    let actor = AktorNew {
        name: "cleanup grace".into(),
        kind: AktorKind::TokioTask {
            stuck: AktorStuck::Cancel,
            runtime: tokio::runtime::Handle::current(),
        },
        start: AktorStart::Ready(async || ()),
        end: async move |()| {
            let _lasted = Lasted(tokio::time::Instant::now(), took);
            tokio::time::sleep(Duration::from_secs(7)).await;
        },
    }
    .hooks(hooks);

    let actors = aktor_main(main_setup(Duration::from_secs(5), async |app| {
        app.start(actor, ()).await
    }))
    .await
    .er_test()?;
    let lease = received.await.er_test()?;

    actors.close_now();
    cancelled.notified().await;
    drop(lease);
    actors.wait_until_closed().await;

    assert!(*end_took.lock().unwrap() >= Duration::from_millis(40));

    Ok(())
}

#[tokio::test]
async fn newest_at_close() -> ErTest {
    let actor = AktorNew {
        name: "counter task".into(),
        kind: AktorKind::TokioTask {
            stuck: AktorStuck::Cancel,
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

    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    drop(task_wait(&actors, entered.clone(), release.clone()).push());
    entered.notified().await;

    let (input, mut output) = task_echo::latest(&actors);
    let input: aktor::AktorLatestOf<task_echo> = input.stored();
    input.send(4);
    input.send(5);

    let closing = actors.close_now();
    release.notify_one();
    closing.await.er_test()?;

    assert_eq!(output.next().await, Some(5));

    Ok(())
}

#[tokio::test]
async fn intervals() -> ErTest {
    let tick = Arc::new(Notify::new());
    let ping = tick.clone();
    let actor = AktorNew {
        name: "interval task".into(),
        kind: AktorKind::TokioTask {
            stuck: AktorStuck::Cancel,
            runtime: tokio::runtime::Handle::current(),
        },
        start: AktorStart::Ready(async || Counter(std::cell::RefCell::new(0))),
        end: (),
    }
    .hooks(AktorHooks {
        intervals: vec![AktorInterval::new(
            Duration::from_millis(10),
            move |mut counter: AktorOnTaskState<Counter>| {
                let ping = ping.clone();
                async move {
                    *counter.0.get_mut() += 1;
                    ping.notify_one();
                }
            },
        )],
        ..AktorHooks::NONE
    });

    let actors = aktor_main(main_setup(Duration::from_secs(5), async |app| {
        app.start(actor, ()).await
    }))
    .await
    .er_test()?;

    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            tokio::select! {
                biased;
                _ = tick.notified() => break,
                _ = task_add(&actors, 1) => {}
            }
        }
    })
    .await
    .er_test()?;

    actors.close_now().await.er_test()?;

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
async fn end_after_a_broken_payload() -> ErTest {
    let (saved, end) = oneshot::channel();
    let actor = AktorNew {
        name: "failed task".into(),
        kind: AktorKind::TokioTask {
            stuck: AktorStuck::Cancel,
            runtime: tokio::runtime::Handle::current(),
        },
        start: AktorStart::Ready(async || Counter(std::cell::RefCell::new(0))),
        end: move |mut counter: Counter| saved.send(*counter.0.get_mut()).unwrap(),
    };

    let app = aktor_main(main_setup(Duration::from_secs(5), async |app| {
        app.start(actor, ()).await
    }))
    .await
    .er_test()?;

    drop(task_fail(&app).push());
    tokio::time::timeout(Duration::from_secs(2), app.wait_until_closed()).await?;
    assert_eq!(end.await?, 7);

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
                stuck: AktorStuck::Cancel,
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

        drop(task_wait(&actors, entered.clone(), release.clone()).push());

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

        tokio::time::timeout(Duration::from_secs(1), closing)
            .await
            .expect("a call nobody polls kept shutdown alive")
            .er_test()?;

        assert_eq!(waiting.await, 102);
    }

    Ok(())
}

#[tokio::test]
async fn send_futures_for_task_calls() -> ErTest {
    let actor = AktorNew {
        name: "sendable task".into(),
        kind: AktorKind::TokioTask {
            stuck: AktorStuck::Cancel,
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
    tokio::spawn(async move { task_add(&handle, 1).await }).await?;
    tokio::spawn(task_add(&actors.clone(), 1).into_future()).await?;

    actors.close_now().await.er_test()?;

    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn spawned_work_sees_close() -> ErTest {
    let (trigger, wait_trigger) = oneshot::channel::<()>();
    let (done, mut finished) = oneshot::channel();

    let actor = AktorNew {
        name: "task loop".into(),
        kind: AktorKind::TokioTask {
            stuck: AktorStuck::Cancel,
            runtime: tokio::runtime::Handle::current(),
        },
        start: AktorStart::Ready(async move || {
            aktor_spawn(
                async move {
                    wait_trigger.await.unwrap();
                    tokio::task::yield_now().await;
                    done.send(()).unwrap();
                },
                aktor::AktorAtStop::MustFinish,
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
    tokio::time::timeout(Duration::from_secs(2), closing)
        .await
        .expect("close_now did not stop the task actor")
        .er_test()?;

    Ok(())
}

#[aktor]
async fn task_yields(counter: &mut Counter, times: u32) {
    for _ in 0..times {
        tokio::task::yield_now().await;
    }
    *counter.0.get_mut() += 1;
}

#[tokio::test]
async fn busy_thread() -> ErTest {
    let (saved, save) = oneshot::channel();
    let actor = AktorNew {
        name: "behind the others".into(),
        kind: AktorKind::TokioTask {
            stuck: AktorStuck::Cancel,
            runtime: tokio::runtime::Handle::current(),
        },
        start: AktorStart::Ready(async || Counter(std::cell::RefCell::new(0))),
        end: async move |mut counter: Counter| {
            for _ in 0..8 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            let _ = saved.send(*counter.0.get_mut());
        },
    };
    let setup = main_setup(Duration::from_millis(200), async |app| {
        app.start(actor, ()).await
    });
    let app = aktor_main(setup).await.er_test()?;

    let others = tokio::spawn(async {
        loop {
            std::thread::sleep(Duration::from_millis(30));
            tokio::task::yield_now().await;
        }
    });

    for _ in 0..100 {
        drop(task_yields(&app, 0).push());
    }
    drop(task_yields(&app, 10).push());
    for _ in 0..20 {
        for _ in 0..100 {
            drop(task_yields(&app, 0).push());
        }
        tokio::task::yield_now().await;
    }

    let closed = app.close_now().await;
    others.abort();

    closed.er_test()?;
    assert_eq!(save.await?, 2101);
    Ok(())
}
