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

        thread::park_timeout(deadline.saturating_duration_since(Instant::now()));
        assert!(Instant::now() < deadline, "shared caller lost its wake");
    }
}

#[derive(Er)]
pub struct CheckErr;
pub async fn check(spawner: Spawner) -> ErResult<(), CheckErr> {
    callbacks().await.er(())?;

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
        kind: AktorKind::EmbassyCrossCore,
        start: aktor::AktorStart::Ready(async || Sensor {
            readings: Rc::new(RefCell::new(Vec::new())),
        }),
        end: async move |sensor: Sensor| {
            *cleaned.borrow_mut() = sensor.readings.borrow().clone();
        },
    }
    .capacity(1)
    .hooks(AktorHooks {
        intervals: vec![AktorInterval::new(
            Duration::from_millis(1),
            async move |_: &mut Sensor| {
                ticks.set(ticks.get() + 1);
                ticked.signal(());
            },
        )],
        before_each: move |_: &mut Sensor, _: AktorOperation| log.set(log.get() + 1),
        after_each: (),
    });

    let app = start_on(spawner, async |app| app.start(setup, ()).await)
        .await
        .er(())?;

    interval_ready.wait().await;
    assert!(intervals.get() > 0);
    assert!(matches!(
        record(&app, 0).await.er(())?,
        Err((SensorError { value: 0 }, _))
    ));
    assert_eq!(record_many(&app, vec![4, 5]).await.er(())?.er(())?, 2);

    let entered = Arc::new(Signal::new());
    let released = Arc::new(Signal::new());
    let prepared: SharedGate = Arc::new(Signal::new());
    let caller = AktorCrossCore::clone(&app);
    let in_call = entered.clone();
    let release = released.clone();
    let queued = prepared.clone();
    let caller = thread::spawn(move || {
        run(async move {
            drop(hold_shared(&caller, in_call, release).push());
            entered.wait().await;

            let mut ordinary = record(&caller, 2).into_future();
            assert!((&mut ordinary).now_or_never().is_none());
            assert!(record(&caller, 3).into_future().now_or_never().is_none());

            let (input, mut output) = record::latest(&caller);

            input.send(9);
            input.send(10);
            input.send(11);
            queued.signal(());
            output.next().await.er_flat().er_flat().er(())?;
            ordinary.await.er_flat().er(())?;
            assert!(output.next().await.is_none());
            drop(input);
            ErOk::<_, CheckErr>(())
        })
    });

    prepared.wait().await;
    app.close_now();
    released.signal(());

    let report = app.close_now().await;

    assert!(!report.failed(), "{report}");

    while !caller.is_finished() {
        Timer::after_millis(1).await;
    }

    caller.join().unwrap()?;
    assert_eq!(*stored.borrow(), [4, 5, 1, 11, 2]);
    assert!(before.get() >= 6);

    let app = start_on(spawner, boot).await.er(())?;

    assert_eq!(record(&app.sensor, 4).await.er(())?, 1);

    let callers: Vec<_> = (0..4)
        .map(|caller| {
            let handle = app.shared.clone();

            thread::spawn(move || {
                run(async move {
                    for _ in 0..8 {
                        record(&handle, caller + 1).await.er_flat().er(())?;
                    }
                    ErOk::<_, CheckErr>(())
                })
            })
        })
        .collect();

    while callers.iter().any(|caller| !caller.is_finished()) {
        Timer::after_millis(1).await;
    }

    for caller in callers {
        caller.join().expect("shared caller panicked")?;
    }

    assert_eq!(record_many(&app.shared, vec![]).await.er(())?.er(())?, 32);

    let shared = app.shared.clone();
    let reply = record(&shared, 85).push();
    let report = app.close_now().await;

    report.into_result().er(())?;
    assert_eq!(reply.await.er(())?.er(())?, 33);

    cancellation().await;

    Ok(())
}

async fn start_sensor(
    capacity: usize,
    readings: Rc<RefCell<Vec<u32>>>,
    intervals: Vec<AktorInterval<Sensor, AktorKind::EmbassyCrossCore>>,
) -> (
    AktorMain<AktorCrossCore<Sensor>, embassy::AktorGroup>,
    Driver,
) {
    let sensor = AktorNew {
        name: "shared sensor".into(),
        kind: AktorKind::EmbassyCrossCore,
        start: AktorStart::Ready(async move || Sensor { readings }),
        end: (),
    }
    .capacity(capacity)
    .hooks(AktorHooks {
        intervals,
        before_each: (),
        after_each: (),
    });
    let (opening, mut running) = manual::launch(
        local::clock::Embassy,
        async |app| app.start(sensor, ()).await,
        Duration::from_secs(5),
        |_| {},
    );
    let mut opening = core::pin::pin!(opening);
    let app = poll_fn(|cx| {
        assert!(running.as_mut().poll(cx).is_pending());
        opening.as_mut().poll(cx)
    })
    .await
    .unwrap();

    (app, running)
}

async fn interval_delay() {
    let ticks = Rc::new(Cell::new(0));
    let tick = ticks.clone();
    let every = Duration::from_millis(100);
    let intervals = vec![AktorInterval::new(every, async move |_: &mut Sensor| {
        tick.set(tick.get() + 1)
    })];
    let (app, mut running) = start_sensor(1, Rc::default(), intervals).await;

    Timer::after(embassy_time::Duration::from_millis(100)).await;
    assert!(support::poll(&mut running).is_pending());
    assert_eq!(ticks.get(), 1);

    let entered = Arc::new(Signal::new());
    let released = Arc::new(Signal::new());
    let mut request = Box::pin(hold_shared(&app, entered.clone(), released.clone()).into_future());

    assert!(support::poll(&mut request).is_pending());
    assert!(support::poll(&mut running).is_pending());
    entered.wait().await;
    Timer::after(embassy_time::Duration::from_millis(200)).await;
    released.signal(());
    assert!(support::poll(&mut running).is_pending());
    assert!(support::poll(&mut request).is_ready());
    assert!(support::poll(&mut running).is_pending());
    assert_eq!(ticks.get(), 2);

    let closed = app.close_now();
    running.await;
    closed.await.into_result().unwrap();
}

async fn cancellation() {
    let driver = Rc::new(RefCell::new(None));
    let stored = driver.clone();
    let cleaned = Rc::new(Cell::new(false));
    let cleanup = cleaned.clone();
    let setup = AktorNew {
        name: "cancelled shared sensor".into(),
        kind: AktorKind::EmbassyCrossCore,
        start: aktor::AktorStart::Ready(async || Sensor {
            readings: Rc::new(RefCell::new(Vec::new())),
        }),
        end: async move |_: Sensor| {
            cleanup.set(true);
        },
    };

    let mut ready = Box::pin(aktor_main(AktorLocalMainSetup {
        clock: local::clock::Embassy,
        spawn: move |future| *stored.borrow_mut() = Some(future),
        start: async |app| app.start(setup, ()).await,
        on_close: |_| {},
        grace: Duration::from_secs(5),
    }));

    let app = core::future::poll_fn(|cx| {
        let result = ready.as_mut().poll(cx);

        if let Some(driver) = driver.borrow_mut().as_mut() {
            assert!(driver.as_mut().poll(cx).is_pending());
        }

        result
    })
    .await
    .unwrap();
    drop(ready);

    let (input, mut output) = record::latest(&app);
    assert!(output.next().now_or_never().is_none());

    let entered = Arc::new(Signal::new());
    let reply = hold_shared(&app, entered.clone(), Arc::new(Signal::new())).push();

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

    let report = app.close_now().await;

    assert!(report.failed());
    assert!(!cleaned.get());
    assert!(matches!(
        app.completion().await,
        Err((cross_core::OwnerError::Completion, _))
    ));
    assert!(app.downgrade().upgrade().is_none());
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
        input: record::Sender<cross_core::AktorCrossCoreLatestSender<(u32,)>>,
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
        _input: record::Sender<cross_core::AktorCrossCoreLatestSender<(u32,)>>,
        dropped: Arc<std::sync::atomic::AtomicBool>,
    }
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

    let readings = Rc::new(RefCell::new(Vec::new()));
    let (app, mut running) = start_sensor(1, readings.clone(), vec![]).await;
    let (input, mut output) = record::latest(&app);
    let waker = Waker::from(Arc::new(Reenter {
        input: input.clone(),
        sent: std::sync::atomic::AtomicBool::new(false),
    }));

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

    let closed = app.close_now();
    running.await;
    closed.await.into_result().er(())?;
    assert_eq!(*readings.borrow(), [85]);

    Ok(())
}

#[derive(Er)]
struct ReplyWakeErr;
async fn reply_wake() -> ErResult<(), ReplyWakeErr> {
    let readings = Rc::new(RefCell::new(Vec::new()));
    let (app, mut running) = start_sensor(1, readings.clone(), vec![]).await;
    let mut reply = record(&app, 85).push();
    assert!(reply.try_take().is_none());

    let count = std::sync::Arc::new(CountWake(core::sync::atomic::AtomicUsize::new(0)));
    let waker = Waker::from(count.clone());

    assert!(
        Pin::new(&mut reply)
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    assert!(reply.try_take().is_none());

    // Closing also wakes the reply, so check the answer's wake first.
    assert!(support::poll(&mut running).is_pending());
    assert!(
        count.0.load(Ordering::Relaxed) > 0,
        "try_take replaced the shared reply waker"
    );

    let closed = app.close_now();
    running.await;
    closed.await.into_result().er(())?;

    assert_eq!(reply.try_take().er(())?.er(())?.er(())?, 1);
    assert!(reply.try_take().is_none());
    assert_eq!(*readings.borrow(), [85]);

    Ok(())
}

#[derive(Er)]
struct IntervalCheckErr;
async fn interval_fairness() -> ErResult<(), IntervalCheckErr> {
    let every = Duration::from_millis(1);
    let ticks = Rc::new(Cell::new(0));
    let tick = ticks.clone();
    let intervals = vec![AktorInterval::new(every, async move |_: &mut Sensor| {
        tick.set(tick.get() + 1)
    })];
    let (app, mut running) = start_sensor(4, Rc::default(), intervals).await;

    let entered = Arc::new(Signal::new());
    let release = Arc::new(Signal::new());
    let mut replies = Vec::new();

    for _ in 0..4 {
        replies.push(hold_shared(&app, entered.clone(), release.clone()).push());
    }

    assert!(support::poll(&mut running).is_pending());

    let (input, mut results) = record(&app, 2).latest();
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

    let closed = app.close_now();
    poll_fn(|cx| {
        release.signal(());
        running.as_mut().poll(cx)
    })
    .await;

    for reply in replies {
        reply.await.er(())?;
    }

    drop(input);
    closed.await.into_result().er(())?;

    assert!(
        ran_latest,
        "intervals starved latest until the ordinary queue drained"
    );
    assert!(ticks.get() > 0);

    let ticks = Rc::new(Cell::new(0));
    let tick = ticks.clone();
    let intervals = vec![AktorInterval::new(every, async move |_: &mut Sensor| {
        tick.set(tick.get() + 1)
    })];
    let (app, mut running) = start_sensor(1, Rc::default(), intervals).await;

    Timer::after(embassy_time::Duration::from_millis(2)).await;

    let (input, _results) = record::latest(&app);

    for value in 0..3 {
        input.send(value);
        assert!(support::poll(&mut running).is_pending());
    }

    assert!(
        ticks.get() > 0,
        "continuous latest work starved the due interval"
    );

    let closed = app.close_now();
    running.await;
    closed.await.into_result().er(())?;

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
    };
    let report = Rc::new(Cell::new(None));
    let observed = report.clone();
    let setup = AktorNew {
        name: "stopping shared setup".into(),
        kind: AktorKind::EmbassyCrossCore,
        start: aktor::AktorStart::Ready(async move || {
            begin.signal(());
            gate.wait().await;
            0_u32
        }),
        end: async move |_: u32| {
            end.set(end.get() + 1);
        },
    };
    let started = aktor_main(AktorLocalMainSetup {
        clock: local::clock::Embassy,
        spawn,
        start: async |app| app.start(setup, ()).await,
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

#[derive(Er)]
struct BootErr(&'static str);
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
            kind: AktorKind::Custom(async move |inbox: aktor::AktorInbox<'_, ()>| {
                if runtime_failure {
                    fault.wait().await;
                    return Err(((), String::from("earlier runtime failure")));
                }

                local::serve(inbox).await;
                Ok(())
            }),
            start: aktor::AktorStart::Ready(async || ()),
            end: (),
        };
        let settings = AktorNew {
            name: "bad settings".into(),
            kind: AktorKind::EmbassyCrossCore,
            start: aktor::AktorStart::Try(async move || -> ErResult<u32, CheckErr> {
                gate.wait().await;
                er_bail!(CheckErr, "invalid settings")
            }),
            end: (),
        };
        let (spawned, mut driver) = manual::launch(
            local::clock::Embassy,
            async |app| -> ErResult<(), BootErr> {
                app.start(sibling, ()).await;
                app.start(settings, ()).await.er("bad settings")?;

                Ok(())
            },
            Duration::from_secs(5),
            move |report| *observed.borrow_mut() = Some(report),
        );
        let mut opening = Box::pin(spawned);

        for _ in 0..2 {
            assert!(support::poll(&mut opening).is_pending());
            assert!(support::poll(&mut driver).is_pending());
        }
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

async fn stuck_call_end(spawner: Spawner) {
    let ended = Rc::new(Cell::new(false));
    let cleaned = ended.clone();
    let setup = AktorNew {
        name: "stuck sensor".into(),
        kind: AktorKind::EmbassyCrossCore,
        start: aktor::AktorStart::Ready(async || Sensor {
            readings: Rc::new(RefCell::new(Vec::new())),
        }),
        end: async move |_: Sensor| {
            cleaned.set(true);
        },
    };

    let app = aktor_main(AktorLocalMainSetup {
        clock: local::clock::Embassy,
        spawn: move |driver| spawn_driver(spawner, driver),
        start: async |app| app.start(setup, ()).await,
        on_close: |_| {},
        grace: Duration::from_millis(200),
    })
    .await
    .unwrap();

    let entered = Arc::new(Signal::new());
    let never: SharedGate = Arc::new(Signal::new());
    let caller = AktorCrossCore::clone(&app);
    let in_call = entered.clone();
    let caller = thread::spawn(move || {
        run(async move {
            let held = hold_shared(&caller, in_call, never).into_future();
            let result = embassy_time::with_timeout(embassy_time::Duration::from_secs(3), held)
                .await
                .unwrap();

            let Err(delivery) = result else {
                panic!("cut call returned a value");
            };
            delivery
        })
    });

    entered.wait().await;
    let report = app.close_now().await;

    assert!(
        ended.get(),
        "end didn't run after the stuck call was cut: {report}"
    );

    let delivery = caller.join().unwrap();
    assert_eq!(delivery.0, aktor::cross_core::AktorDeliveryError);
}
