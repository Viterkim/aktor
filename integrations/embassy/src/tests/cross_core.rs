use super::*;
use aktor::cross_core;
use core::future::IntoFuture;
use embassy_sync::blocking_mutex::raw::CriticalSectionRawMutex;
use std::{
    future::poll_fn,
    sync::Arc,
    task::Wake,
    thread,
    time::{Duration, Instant},
};

type SharedGate = Arc<Signal<CriticalSectionRawMutex, ()>>;

#[aktor]
async fn hold_shared(sensor: &mut Sensor, entered: SharedGate, release: SharedGate) -> usize {
    let readings = sensor.readings.clone();

    entered.signal(());
    release.wait().await;
    readings.borrow_mut().push(1);
    readings.borrow().len()
}

struct ThreadWake(thread::Thread);
impl Wake for ThreadWake {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.unpark();
    }
}

fn run<F: Future>(future: F) -> F::Output {
    let deadline = Instant::now() + Duration::from_secs(5);
    let waker = Waker::from(Arc::new(ThreadWake(thread::current())));
    let mut cx = Context::from_waker(&waker);
    let mut future = core::pin::pin!(future);

    loop {
        if let Poll::Ready(result) = future.as_mut().poll(&mut cx) {
            return result;
        }

        assert!(Instant::now() < deadline, "shared caller lost its wake");
        thread::park_timeout(deadline.saturating_duration_since(Instant::now()));
    }
}

#[derive(Er)]
pub struct CheckErr;
pub async fn check(spawner: Spawner) -> ErResult<(), CheckErr> {
    callbacks().await.er(())?;

    shutdown_timeout().await;

    interval_delay().await;

    interval_fairness().await.er(())?;

    stopping_startup(true).await;

    stopping_startup(false).await;

    startup_origin().await;

    reply_wake().await.er(())?;

    stuck_call_end(spawner).await;

    let stored = Rc::new(RefCell::new(Vec::new()));
    let cleaned = stored.clone();
    let intervals = Rc::new(Cell::new(0));
    let ticks = intervals.clone();
    let interval_ready = Rc::new(Signal::<NoopRawMutex, ()>::new());
    let ticked = interval_ready.clone();
    let before = Rc::new(Cell::new(0));
    let log = before.clone();
    let setup = AktorNew {
        name: "shared sensor".into(),
        kind: AktorKind::EmbassyCrossCore(move |future| {
            spawner.spawn(setup_driver(future).er(())?);
            Ok::<(), (crate::SpawnDriverErr, String)>(())
        }),
        start: aktor::AktorStart::Ready(async || Sensor {
            readings: Rc::new(RefCell::new(Vec::new())),
        }),
        end: async move |sensor: Sensor| {
            *cleaned.borrow_mut() = sensor.readings.borrow().clone();
        },
        hooks: AktorHooks {
            intervals: vec![AktorInterval::new(
                Duration::from_millis(1),
                async move |_: &mut Sensor| {
                    ticks.set(ticks.get() + 1);
                    ticked.signal(());
                },
            )],
            before_each: move |_: &mut Sensor, _: operation::Operation| log.set(log.get() + 1),
            after_each: (),
        },
        capacity: 1,
    };

    let actors = aktor_start(AktorSetup {
        actors: setup,
        on_close: |_| {},
        grace: Duration::from_secs(5),
    });
    let (actors, _) = actors.await.unwrap();

    interval_ready.wait().await;
    assert!(intervals.get() > 0);
    assert!(matches!(
        record(&actors, 0).await.er(())?,
        Err((SensorError { value: 0 }, _))
    ));
    assert_eq!(record_many(&actors, vec![4, 5]).await.er(())?.er(())?, 2);

    let entered = Arc::new(Signal::new());
    let released = Arc::new(Signal::new());
    let prepared: SharedGate = Arc::new(Signal::new());
    let caller = cross_core::Handle::clone(&actors);
    let in_call = entered.clone();
    let release = released.clone();
    let queued = prepared.clone();
    let finished = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let done = finished.clone();
    let caller = thread::spawn(move || {
        run(async move {
            let mut held = hold_shared(&caller, in_call, release).send().await.unwrap();
            assert!(matches!(
                held.timeout(Duration::from_millis(1)).await,
                Err(aktor::AktorTimeoutError { .. })
            ));
            drop(held);

            let ordinary = record(&caller, 2).send().await.unwrap();

            assert!(record(&caller, 3).send().now_or_never().is_none());

            let (input, mut output) = record::latest(&caller);

            input.send(9);
            input.send(10);
            input.send(11);
            queued.signal(());
            assert!(output.next().await.unwrap().unwrap().is_ok());
            assert!(ordinary.await.unwrap().is_ok());
            assert!(output.next().await.is_none());
            drop(input);
            done.store(true, std::sync::atomic::Ordering::SeqCst);
        })
    });

    entered.wait().await;
    prepared.wait().await;
    actors.close_now();
    released.signal(());

    actors.close_now();
    let report = actors.wait_until_closed().await;

    assert!(!report.failed(), "{report}");

    while !finished.load(std::sync::atomic::Ordering::SeqCst) {
        Timer::after_millis(1).await;
    }

    caller.join().unwrap();
    assert_eq!(*stored.borrow(), [4, 5, 1, 11, 2]);
    assert!(before.get() >= 6);

    let (handle, owner) = cross_core::channel::<Sensor>(1).unwrap();
    let (input, mut output) = record::latest(&handle);

    assert!(output.next().now_or_never().is_none());
    drop(owner);
    assert!(matches!(
        handle.completion().await,
        Err((cross_core::OwnerError::Completion, _))
    ));
    assert!(matches!(
        output.next().await,
        Some(Err((aktor::cross_core::AktorDeliveryError, _)))
    ));
    assert!(output.next().await.is_none());
    drop(input);
    assert!(handle.downgrade().upgrade().is_none());

    let (handle, owner) = cross_core::channel::<Sensor>(1).unwrap();
    let mut request = record(&handle, 85).into_future();

    assert!(support::poll(&mut request).is_pending());

    let reply = request.send().await.unwrap();
    let completion = handle.shutdown();

    owner
        .run_with(
            async || {
                Ok(Sensor {
                    readings: Rc::new(RefCell::new(Vec::new())),
                })
            },
            async |sensor| {
                assert_eq!(*sensor.readings.borrow(), [85]);
                Ok(())
            },
        )
        .await
        .unwrap();

    assert_eq!(reply.await.er(())?.er(())?, 1);
    assert!(completion.await.is_ok());

    let actors = aktor_start(AktorSetup {
        actors: (shared_sensor_setup(spawner), sensor_setup(spawner)),
        on_close: |_| {},
        grace: Duration::from_secs(5),
    });
    let (actors, _) = actors.await.unwrap();

    assert_eq!(record(&actors.1, 4).await.er(())?.er(())?, 1);

    let done = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let callers: Vec<_> = (0..4)
        .map(|caller| {
            let handle = actors.0.clone();
            let done = done.clone();

            thread::spawn(move || {
                run(async move {
                    let result = async {
                        for _ in 0..8 {
                            record(&handle, caller + 1).await.er(())?.er(())?;
                        }
                        ErOk::<_, CheckErr>(())
                    }
                    .await;
                    done.fetch_add(1, Ordering::SeqCst);
                    result
                })
            })
        })
        .collect();

    while done.load(Ordering::SeqCst) != 4 {
        Timer::after_millis(1).await;
    }

    for caller in callers {
        caller.join().expect("shared caller panicked")?;
    }

    assert_eq!(record_many(&actors.0, vec![]).await.er(())?.er(())?, 32);

    let shared = actors.0.clone();
    let reply = record(&shared, 85).send().await.unwrap();
    actors.close_now();
    let report = actors.wait_until_closed().await;

    assert!(!report.failed());
    assert_eq!(reply.await.er(())?.er(())?, 33);

    cancellation().await;

    Ok(())
}

async fn shutdown_timeout() {
    fn expired(
        future: impl Future<
            Output = Result<
                Result<usize, (aktor::cross_core::AktorDeliveryError, String)>,
                AktorTimeoutError,
            >,
        >,
    ) {
        let mut timeout = Box::pin(future);

        assert!(support::poll(&mut timeout).is_pending());

        let Poll::Ready(Err(_)) = support::poll(&mut timeout) else {
            panic!("held call did not time out during shutdown");
        };
    }

    async fn held<M: Copy + Send + Sync + 'static>(
        handle: &cross_core::Handle<Sensor, (), M>,
        mut running: aktor::message::LocalFuture<'static, ()>,
        stop: impl FnOnce(),
        reply_only: bool,
    ) {
        assert!(support::poll(&mut running).is_pending());

        let entered = Arc::new(Signal::new());
        let released = Arc::new(Signal::new());
        let mut request = hold_shared(handle, entered.clone(), released.clone()).into_future();

        assert!(support::poll(&mut request).is_pending());
        assert!(support::poll(&mut running).is_pending());
        entered.wait().await;

        stop();

        if reply_only {
            expired(request.send().await.unwrap().timeout(Duration::ZERO))
        } else {
            expired(request.timeout(Duration::ZERO))
        }

        let completed = handle.completion();

        released.signal(());
        running.await;
        completed.await.unwrap();

        let waiting = record(handle, 0).send();
        assert!(matches!(
            waiting.await,
            Err((aktor::cross_core::AktorDeliveryError, _))
        ));
    }

    for managed in [false, true] {
        for reply_only in [false, true] {
            let readings = Rc::new(RefCell::new(Vec::new()));
            let stored = readings.clone();
            if managed {
                let driver = Rc::new(RefCell::new(None));
                let scheduled = driver.clone();
                let setup = AktorNew {
                    name: "closing sensor".into(),
                    kind: AktorKind::EmbassyCrossCore(move |future| {
                        *scheduled.borrow_mut() = Some(future);
                        Ok::<(), ((), String)>(())
                    }),
                    start: AktorStart::Ready(async move || Sensor { readings: stored }),
                    end: (),
                    hooks: AktorHooks::NONE,
                    capacity: 1,
                };
                let mut opening = core::pin::pin!(aktor_start(AktorSetup {
                    actors: setup,
                    on_close: |_| {},
                    grace: Duration::from_secs(5),
                }));
                let mut running = driver.borrow_mut().take().unwrap();
                let (app, _) = poll_fn(|cx| {
                    assert!(running.as_mut().poll(cx).is_pending());
                    opening.as_mut().poll(cx)
                })
                .await
                .unwrap();
                held(
                    &app,
                    running,
                    || {
                        app.close_now();
                    },
                    reply_only,
                )
                .await;
            } else {
                let (handle, owner) = cross_core::channel::<Sensor>(1).unwrap();
                let running: aktor::message::LocalFuture<'static, ()> = Box::pin(async move {
                    owner
                        .run_with(
                            async move || Ok(Sensor { readings: stored }),
                            async |_| Ok(()),
                        )
                        .await
                        .unwrap();
                });
                held(&handle, running, || drop(handle.shutdown()), reply_only).await;
            }
            assert_eq!(*readings.borrow(), [1]);
        }
    }
}

async fn interval_delay() {
    let ticks = Rc::new(Cell::new(0));
    let tick = ticks.clone();
    let every = Duration::from_millis(100);
    let (handle, mut owner) = cross_core::channel::<Sensor>(1).unwrap();

    owner.set_intervals(vec![AktorInterval::new(
        every,
        async move |_: &mut Sensor| tick.set(tick.get() + 1),
    )]);

    let mut running = Box::pin(owner.run_with(
        async || {
            Ok(Sensor {
                readings: Rc::new(RefCell::new(Vec::new())),
            })
        },
        async |_| Ok(()),
    ));

    assert!(support::poll(&mut running).is_pending());
    Timer::after(embassy_time::Duration::from_millis(100)).await;
    assert!(support::poll(&mut running).is_pending());
    assert_eq!(ticks.get(), 1);

    let entered = Arc::new(Signal::new());
    let released = Arc::new(Signal::new());
    let mut request =
        Box::pin(hold_shared(&handle, entered.clone(), released.clone()).into_future());

    assert!(support::poll(&mut request).is_pending());
    assert!(support::poll(&mut running).is_pending());
    entered.wait().await;
    Timer::after(embassy_time::Duration::from_millis(200)).await;
    released.signal(());
    assert!(support::poll(&mut running).is_pending());
    assert!(support::poll(&mut request).is_ready());
    assert!(support::poll(&mut running).is_pending());
    assert_eq!(ticks.get(), 2);

    let completed = handle.shutdown();

    running.await.unwrap();
    completed.await.unwrap();
}

async fn cancellation() {
    let driver = Rc::new(RefCell::new(None));
    let stored = driver.clone();
    let cleaned = Rc::new(Cell::new(false));
    let cleanup = cleaned.clone();
    let setup = AktorNew {
        name: "cancelled shared sensor".into(),
        kind: AktorKind::EmbassyCrossCore(move |future| {
            *stored.borrow_mut() = Some(future);
            Ok::<(), ((), String)>(())
        }),
        start: aktor::AktorStart::Ready(async || Sensor {
            readings: Rc::new(RefCell::new(Vec::new())),
        }),
        end: async move |_: Sensor| {
            cleanup.set(true);
        },
        hooks: AktorHooks::NONE,
        capacity: 32,
    };

    let actors = aktor_start(AktorSetup {
        actors: setup,
        on_close: |_| {},
        grace: Duration::from_secs(5),
    });
    let mut ready = Box::pin(actors);

    let (actors, _) = core::future::poll_fn(|cx| {
        let result = ready.as_mut().poll(cx);

        if let Some(driver) = driver.borrow_mut().as_mut() {
            assert!(driver.as_mut().poll(cx).is_pending());
        }

        result
    })
    .await
    .unwrap();
    drop(ready);

    let (input, mut output) = record::latest(&actors);
    let entered = Arc::new(Signal::new());
    let reply = hold_shared(&actors, entered.clone(), Arc::new(Signal::new()))
        .send()
        .await
        .unwrap();

    assert!(
        driver
            .borrow_mut()
            .as_mut()
            .unwrap()
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    entered.wait().await;
    drop(driver.borrow_mut().take());

    actors.close_now();
    let report = actors.wait_until_closed().await;

    assert!(report.failed());
    assert!(!cleaned.get());
    assert!(matches!(
        reply.await,
        Err((aktor::cross_core::AktorDeliveryError, _))
    ));
    assert!(matches!(
        output.next().await,
        Some(Err((aktor::cross_core::AktorDeliveryError, _)))
    ));
    assert!(output.next().await.is_none());
    drop(input);
}

#[derive(Er)]
struct CallbacksErr;
async fn callbacks() -> ErResult<(), CallbacksErr> {
    struct Reenter {
        input: record::Sender<cross_core::LatestSender<(u32,)>>,
        sent: std::sync::atomic::AtomicBool,
    }
    impl Wake for Reenter {
        fn wake(self: Arc<Self>) {
            self.wake_by_ref();
        }

        fn wake_by_ref(self: &Arc<Self>) {
            if !self.sent.swap(true, std::sync::atomic::Ordering::SeqCst) {
                self.input.send(85);
            }
        }
    }
    struct DropSender {
        _input: record::Sender<cross_core::LatestSender<(u32,)>>,
        dropped: Arc<std::sync::atomic::AtomicBool>,
    }
    // This waker tests destruction, including the sender it owns.
    #[allow(clippy::manual_noop_waker)]
    impl Wake for DropSender {
        fn wake(self: Arc<Self>) {}
    }
    impl Drop for DropSender {
        fn drop(&mut self) {
            self.dropped
                .store(true, std::sync::atomic::Ordering::SeqCst);
        }
    }

    let (handle, owner) = cross_core::channel::<Sensor>(1).unwrap();
    let (input, mut output) = record::latest(&handle);
    let waker = Waker::from(Arc::new(Reenter {
        input: input.clone(),
        sent: std::sync::atomic::AtomicBool::new(false),
    }));
    let mut running = Box::pin(owner.run_with(
        async || {
            Ok(Sensor {
                readings: Rc::new(RefCell::new(Vec::new())),
            })
        },
        async |sensor| {
            assert_eq!(*sensor.readings.borrow(), [85]);
            Ok(())
        },
    ));

    assert!(
        running
            .as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );

    let dropped = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let old = Waker::from(Arc::new(DropSender {
        _input: input.clone(),
        dropped: dropped.clone(),
    }));

    assert!(
        core::pin::pin!(output.next())
            .as_mut()
            .poll(&mut Context::from_waker(&old))
            .is_pending()
    );
    drop(old);
    assert!(output.next().now_or_never().is_none());
    assert!(dropped.load(std::sync::atomic::Ordering::SeqCst));
    input.send(1);
    assert!(
        running
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    assert_eq!(output.next().await.er(())?.er(())?.er(())?, 1);

    let complete = handle.shutdown();

    running.await.unwrap();
    complete.await.unwrap();

    Ok(())
}

#[derive(Er)]
struct ReplyWakeErr;
async fn reply_wake() -> ErResult<(), ReplyWakeErr> {
    let (handle, owner) = cross_core::channel::<Sensor>(1).unwrap();
    let mut reply = record(&handle, 1).send().await.unwrap();

    assert!(reply.try_take().is_none());

    let count = std::sync::Arc::new(CountWake(core::sync::atomic::AtomicUsize::new(0)));
    let waker = Waker::from(count.clone());

    assert!(
        Pin::new(&mut reply)
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    assert!(reply.try_take().is_none());

    let completed = handle.shutdown();

    owner
        .run_with(
            async || {
                Ok(Sensor {
                    readings: Rc::new(RefCell::new(Vec::new())),
                })
            },
            async |_| Ok(()),
        )
        .await
        .unwrap();

    assert!(
        count.0.load(Ordering::Relaxed) > 0,
        "try_take replaced the shared reply waker"
    );
    assert_eq!(reply.try_take().er(())?.er(())?.er(())?, 1);
    assert!(reply.try_take().is_none());
    completed.await.unwrap();

    Ok(())
}

#[derive(Er)]
struct IntervalCheckErr;
async fn interval_fairness() -> ErResult<(), IntervalCheckErr> {
    let every = Duration::from_millis(1);
    let ticks = Rc::new(Cell::new(0));
    let tick = ticks.clone();
    let (handle, mut owner) = cross_core::channel::<Sensor>(4).unwrap();

    owner.set_intervals(vec![AktorInterval::new(
        every,
        async move |_: &mut Sensor| tick.set(tick.get() + 1),
    )]);

    let entered = Arc::new(Signal::new());
    let release = Arc::new(Signal::new());
    let mut running = Box::pin(owner.run_with(
        async || {
            Ok(Sensor {
                readings: Rc::new(RefCell::new(Vec::new())),
            })
        },
        async |_| Ok(()),
    ));

    assert!(support::poll(&mut running).is_pending());

    let mut replies = Vec::new();

    for _ in 0..4 {
        replies.push(
            hold_shared(&handle, entered.clone(), release.clone())
                .send()
                .await
                .unwrap(),
        );
    }

    assert!(support::poll(&mut running).is_pending());

    let (input, mut results) = record(&handle, 2).latest();
    let mut ran_latest = false;

    for index in 0..4 {
        let mut began = Box::pin(entered.wait());

        poll_fn(|cx| {
            assert!(running.as_mut().poll(cx).is_pending());
            began.as_mut().poll(cx)
        })
        .await;
        Timer::after(embassy_time::Duration::from_millis(2)).await;
        release.signal(());

        for _ in 0..4 {
            assert!(support::poll(&mut running).is_pending());

            if let Poll::Ready(Some(result)) = support::poll(Box::pin(results.next())) {
                result.er(())?.er(())?;
                ran_latest = index < 3;
                break;
            }
        }

        if ran_latest && ticks.get() > 0 {
            break;
        }
    }

    let completed = handle.shutdown();

    poll_fn(|cx| {
        release.signal(());
        running.as_mut().poll(cx)
    })
    .await
    .unwrap();

    for reply in replies {
        reply.await.unwrap();
    }

    drop(input);
    completed.await.unwrap();
    assert!(
        ran_latest,
        "intervals starved latest until the ordinary queue drained"
    );
    assert!(ticks.get() > 0);

    let ticks = Rc::new(Cell::new(0));
    let tick = ticks.clone();
    let (handle, mut owner) = cross_core::channel::<Sensor>(1).unwrap();

    owner.set_intervals(vec![AktorInterval::new(
        every,
        async move |_: &mut Sensor| {
            tick.set(tick.get() + 1);
        },
    )]);

    let mut running = Box::pin(owner.run_with(
        async || {
            Ok(Sensor {
                readings: Rc::new(RefCell::new(Vec::new())),
            })
        },
        async |_| Ok(()),
    ));

    assert!(support::poll(&mut running).is_pending());
    Timer::after(embassy_time::Duration::from_millis(2)).await;

    let (input, _results) = record::latest(&handle);

    for value in 0..3 {
        input.send(value);
        assert!(support::poll(&mut running).is_pending());
    }

    assert!(
        ticks.get() > 0,
        "continuous latest work starved the due interval"
    );
    drop(handle.shutdown());
    running.await.unwrap();

    Ok(())
}

async fn stopping_startup(finish: bool) {
    let driver = Rc::new(RefCell::new(None));
    let stored = driver.clone();
    let entered = Rc::new(Signal::<NoopRawMutex, ()>::new());
    let begin = entered.clone();
    let release = Rc::new(Signal::<NoopRawMutex, ()>::new());
    let gate = release.clone();
    let cleaned = Rc::new(Cell::new(0));
    let end = cleaned.clone();
    let spawn = move |future| {
        *stored.borrow_mut() = Some(future);
        Ok::<(), ((), String)>(())
    };
    let report = Rc::new(Cell::new(None));
    let observed = report.clone();
    let started = aktor_start(AktorSetup {
        actors: AktorNew {
            name: "stopping shared setup".into(),
            kind: AktorKind::EmbassyCrossCore(spawn),
            start: aktor::AktorStart::Ready(async move || {
                begin.signal(());
                gate.wait().await;
                0_u32
            }),
            end: async move |_: u32| {
                end.set(end.get() + 1);
            },
            hooks: AktorHooks::NONE,
            capacity: 32,
        },
        on_close: move |r| observed.set(Some(r)),
        grace: Duration::from_millis(20),
    });
    let mut ready = Box::pin(started);

    assert!(support::poll(&mut ready).is_pending());
    assert!(support::poll(driver.borrow_mut().as_mut().unwrap()).is_pending());
    entered.wait().await;
    drop(ready);
    if finish {
        release.signal(());
    }

    let running = driver.borrow_mut().take().unwrap();
    running.await;
    assert!(report.take().is_some());
    assert_eq!(cleaned.get(), 0);
}

async fn startup_origin() {
    for runtime_failure in [false, true] {
        let notification = Rc::new(RefCell::new(None));
        let observed = notification.clone();

        let release = Rc::new(Signal::<NoopRawMutex, ()>::new());
        let gate = release.clone();
        let fail = Rc::new(Signal::<NoopRawMutex, ()>::new());
        let fault = fail.clone();
        let sibling = AktorNew {
            name: "earlier owner".into(),
            kind: AktorKind::Custom(
                local::clock::Embassy,
                |_| Err::<(), _>(((), String::from("unexpected extra driver"))),
                async move |inbox: aktor::AktorInbox<'_, ()>| {
                    if runtime_failure {
                        fault.wait().await;
                        return Err((
                            local::RunnerError::Failed,
                            String::from("earlier runtime failure"),
                        ));
                    }
                    local::serve_on::<local::clock::Embassy, _>(inbox).await
                },
            ),
            start: aktor::AktorStart::Ready(async || ()),
            end: (),
            capacity: 1,
            hooks: AktorHooks::NONE,
        };
        let (spawned, mut driver) = super::manual::launch(
            (
                sibling,
                AktorNew {
                    name: "bad settings".into(),
                    kind: AktorKind::EmbassyCrossCore(|_| Ok::<(), ((), String)>(())),
                    start: aktor::AktorStart::Try(async move || {
                        gate.wait().await;
                        Err::<u32, _>(((), String::from("invalid settings")))
                    }),
                    end: (),
                    hooks: AktorHooks::NONE,
                    capacity: 32,
                },
            ),
            Duration::from_secs(5),
            move |report| *observed.borrow_mut() = Some(report),
        );
        let mut opening = Box::pin(spawned);

        assert!(support::poll(&mut opening).is_pending());
        assert!(support::poll(&mut driver).is_pending());
        if runtime_failure {
            fail.signal(());
        } else {
            release.signal(());
        }

        let Err(error) = poll_fn(|cx| {
            let _finished = driver.as_mut().poll(cx);
            opening.as_mut().poll(cx)
        })
        .await
        else {
            panic!("startup unexpectedly succeeded");
        };
        assert!(notification.borrow().is_none());
        assert!(
            error.1.contains(if runtime_failure {
                "earlier runtime failure"
            } else {
                "invalid settings"
            }),
            "{}",
            error.1
        );
    }
}

// A call that never finishes gets cut after the grace, and `end` still runs.
async fn stuck_call_end(spawner: Spawner) {
    let ended = Rc::new(Cell::new(false));
    let cleaned = ended.clone();
    let setup = AktorNew {
        name: "stuck sensor".into(),
        kind: AktorKind::EmbassyCrossCore(move |future| {
            spawner.spawn(setup_driver(future).er(())?);
            Ok::<(), (crate::SpawnDriverErr, String)>(())
        }),
        start: aktor::AktorStart::Ready(async || Sensor {
            readings: Rc::new(RefCell::new(Vec::new())),
        }),
        end: async move |_: Sensor| {
            cleaned.set(true);
        },
        hooks: AktorHooks::NONE,
        capacity: 1,
    };

    let actors = aktor_start(AktorSetup {
        actors: setup,
        on_close: |_| {},
        grace: Duration::from_millis(10),
    });
    let (actors, _) = actors.await.unwrap();

    let entered = Arc::new(Signal::new());
    let never: SharedGate = Arc::new(Signal::new());
    let caller = cross_core::Handle::clone(&actors);
    let in_call = entered.clone();
    let caller = thread::spawn(move || {
        run(async move {
            let mut held = hold_shared(&caller, in_call, never).send().await.unwrap();
            let Err(delivery) = held.timeout(Duration::from_secs(3)).await.unwrap() else {
                panic!("cut call returned a value");
            };
            delivery
        })
    });

    entered.wait().await;
    actors.close_now();
    let report = actors.wait_until_closed().await;

    assert!(
        ended.get(),
        "end didn't run after the stuck call was cut: {report}"
    );

    let delivery = caller.join().unwrap();
    assert_eq!(delivery.0, aktor::cross_core::AktorDeliveryError);
}
