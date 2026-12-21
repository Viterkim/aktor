use core::future::IntoFuture;
extern crate std;

use super::*;
use aktor::message::LocalFuture;
use alloc::{boxed::Box, string::String, vec};
use core::{
    cell::Cell,
    future::Future,
    pin::Pin,
    sync::atomic::{AtomicBool, Ordering},
    task::{Context, Poll, Waker},
};
use embassy_executor::{Executor, Spawner};
use futures_util::FutureExt;

mod cross_core;
#[path = "../../../aktor/tests/support/local_group.rs"]
mod manual;
#[allow(unexpected_cfgs)]
#[path = "../../../aktor/tests/support/mod.rs"]
pub mod support;

type ExerciseResult = Rc<RefCell<Option<ErTest>>>;

type Gate = Rc<Signal<NoopRawMutex, ()>>;
#[embassy_executor::task]
async fn exercise(spawner: Spawner, finished: ExerciseResult) {
    let work = async {
        cross_core::check(spawner).await?;

        latest_callbacks().await?;

        driver_cancellation().await;

        restart_after_failure(spawner).await;

        setups(spawner).await?;

        calls(spawner).await?;

        grouped_call().await?;

        listening(spawner).await?;

        grouped().await?;
        ErTest::Ok(())
    };
    *finished.borrow_mut() = Some(work.await);
}

#[embassy_executor::task]
async fn single_driver(driver: LocalFuture<'static, ()>) {
    driver.await;
}

async fn restart_after_failure(spawner: Spawner) {
    for _ in 0..2 {
        let started = aktor_main(AktorLocalMainSetup {
            clock: local::clock::Embassy,
            spawn: move |driver| spawner.spawn(single_driver(driver).unwrap()),
            start: async |_| Err::<(), _>(((), String::from("sensor unavailable"))),
            on_close: |_| {},
            grace: core::time::Duration::from_secs(5),
        });

        assert!(matches!(
            started.await,
            Err((AktorStartError::Application(()), _))
        ));
    }
}

type Started<T, E> = Result<AktorMain<T, embassy::AktorGroup>, (AktorStartError<E>, String)>;

async fn start_on<Start, Output, Form>(
    spawner: Spawner,
    start: Start,
) -> Started<Output::Value, Output::Err>
where
    Start: AsyncFnOnce(&embassy::AktorMainStarting) -> Output,
    Output: AktorJobOutput<Form>,
{
    aktor_main(AktorLocalMainSetup {
        clock: local::clock::Embassy,
        spawn: move |driver| spawn_driver(spawner, driver),
        start,
        on_close: |_| {},
        grace: core::time::Duration::from_secs(5),
    })
    .await
}

#[derive(Er)]
struct CallsErr;
async fn calls(spawner: Spawner) -> ErResult<(), CallsErr> {
    let values = Rc::new(RefCell::new(Vec::new()));
    let readings = values.clone();
    let cleaned = Rc::new(Cell::new(false));
    let cleanup = cleaned.clone();
    let sensor = AktorNew {
        name: "sensor".into(),
        kind: AktorKind::EmbassyLocal,
        start: aktor::AktorStart::Ready(async move || {
            Timer::after_millis(1).await;
            Sensor { readings }
        }),
        end: async move |_: Sensor| {
            Timer::after_millis(1).await;
            cleanup.set(true);
        },
    }
    .capacity(2);
    let app = start_on(spawner, async |app| app.start(sensor, ()).await)
        .await
        .er(())?;

    let mut reply = record(&app, 1).push();

    assert!(reply.try_take().is_none());

    let count = std::sync::Arc::new(CountWake(core::sync::atomic::AtomicUsize::new(0)));
    let waker = Waker::from(count.clone());

    assert!(
        Pin::new(&mut reply)
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    assert!(reply.try_take().is_none());

    while count.0.load(Ordering::Relaxed) == 0 {
        Timer::after_millis(1).await;
    }

    assert_eq!(reply.try_take().er_flat().er(())?, 1);
    assert!(reply.try_take().is_none());

    let mut consumed = record(&app, 0).into_future();

    match (&mut consumed).await {
        Err((SensorError { value: 0 }, _)) => {}
        other => er_bail!((), other),
    }
    assert!(
        std::panic::AssertUnwindSafe(consumed)
            .catch_unwind()
            .await
            .is_err()
    );

    let started = Rc::new(Signal::new());
    let release = Rc::new(Signal::new());
    let first = hold(&app, started.clone(), release.clone()).push();

    started.wait().await;

    assert!(record(&app, 2).into_future().now_or_never().is_none());

    let mut second = record(&app, 3).into_future();
    assert!((&mut second).now_or_never().is_none());
    assert!(record(&app, 4).into_future().now_or_never().is_none());

    let closing = app.close_now();
    release.signal(());
    first.await.er(())?;
    second.await.er(())?;

    let report = closing.await;
    assert!(!report.failed(), "{report}");
    assert!(cleaned.get());
    assert_eq!(*values.borrow(), vec![1, 1, 2, 3]);

    Ok(())
}

type Driver = LocalFuture<'static, Option<aktor::AktorShutdownReport>>;

fn opened<T>(opening: impl Future<Output = T>, driver: &mut Driver) -> T {
    let mut opening = core::pin::pin!(opening);

    for _ in 0..64 {
        if let Poll::Ready(opened) = opening
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
        {
            return opened;
        }

        assert!(support::poll(&mut *driver).is_pending());
    }

    panic!("startup did not finish")
}

fn finish(driver: &mut Driver) -> aktor::AktorShutdownReport {
    for _ in 0..64 {
        if let Poll::Ready(report) = support::poll(&mut *driver) {
            return report.expect("closed without a report");
        }
    }

    panic!("close did not finish")
}

#[test]
fn embassy() -> ErTest {
    if std::env::var_os("AKTOR_TEST_CASE").is_none() {
        let output = support::run_test("tests::embassy", "owner");

        assert!(
            output.status.success(),
            "{}",
            std::string::String::from_utf8_lossy(&output.stderr)
        );
        return Ok(());
    }

    let executor = Box::leak(Box::new(Executor::new()));

    let result = Rc::new(RefCell::new(None));
    executor.run_until(
        |spawner| match exercise(spawner, result.clone()) {
            Ok(task) => spawner.spawn(task),
            Err(error) => *result.borrow_mut() = Some(Err(error).er_test()),
        },
        || result.borrow().is_some(),
    );

    result.borrow_mut().take().er_test()?
}

fn value<S: 'static>(name: &str, state: S) -> impl embassy::AktorDefinition<AktorEmbassy<S>> {
    AktorNew {
        name: name.into(),
        kind: AktorKind::EmbassyLocal,
        start: aktor::AktorStart::Ready(async move || state),
        end: (),
    }
}

#[derive(Er)]
struct GroupedErr;
async fn grouped() -> ErResult<(), GroupedErr> {
    let readings = Rc::new(RefCell::new(Vec::new()));
    let values = readings.clone();
    let cleaned = Rc::new(Cell::new(false));
    let cleanup = cleaned.clone();

    let sensor = AktorNew {
        name: "sensor".into(),
        kind: AktorKind::EmbassyLocal,
        start: aktor::AktorStart::Ready(async move || Sensor { readings: values }),
        end: move |_: Sensor| cleanup.set(true),
    };
    let (opening, closing) = manual::launch(
        local::clock::Embassy,
        async |app| app.start(sensor, ()).await,
        core::time::Duration::from_secs(5),
        async |_| (),
    );
    let work = async {
        let group = opening.await.er(())?;
        let output = async {
            let (search, mut found) = local_search(&group, Rc::<str>::from("kat")).latest();

            search.send(Rc::<str>::from("katten"));
            assert_eq!(found.next().await.as_deref(), Some("katten"));
            drop(search);
            drop(found);

            let (sender, mut results) = record::latest(&group);

            sender.send(7);
            sender.send(8);
            drop(sender);
            assert_eq!(results.next().await.er(())?.er(())?, 1);
            assert!(results.next().await.is_none());
            assert_eq!(record(&group, 9).await.er(())?, 2);
            ErOk::<_, GroupedErr>(())
        }
        .await;

        group.close_now();
        output
    };
    let (report, output) = futures_util::future::join(closing, work).await;
    let report = report.unwrap();

    assert!(!report.failed(), "{report}");
    output?;
    assert_eq!(*readings.borrow(), vec![8, 9]);
    assert!(cleaned.get());

    let failing = AktorNew {
        name: "failed sensor".into(),
        kind: AktorKind::EmbassyLocal,
        start: aktor::AktorStart::Try(async || {
            Err::<Sensor, _>(((), String::from("could not open sensor")))
        }),
        end: (),
    };
    let (opening, closing) = manual::launch(
        local::clock::Embassy,
        async |app| app.start(failing, ()).await,
        core::time::Duration::from_secs(5),
        async |_| (),
    );
    let (report, result) = futures_util::future::join(closing, opening).await;
    let (error, failure) = result.err().expect("failed initializer returned a handle");
    assert!(matches!(error, AktorStartError::Application(_)));

    assert!(failure.contains("could not open sensor"));
    assert!(report.is_none());

    Ok(())
}

#[derive(Er)]
struct ListenErr;
async fn listening(spawner: Spawner) -> ErResult<(), ListenErr> {
    for dropped in [false, true] {
        let readings = Rc::new(RefCell::new(Vec::new()));
        let values = readings.clone();
        let cleaned = Rc::new(Cell::new(false));
        let cleanup = cleaned.clone();

        let plain_readings = Rc::new(RefCell::new(Vec::new()));
        let sensor = AktorNew {
            name: "sensor".into(),
            kind: AktorKind::EmbassyLocal,
            start: aktor::AktorStart::Ready(async move || Sensor { readings: values }),
            end: move |_: Sensor| cleanup.set(true),
        };
        let plain = value(
            "plain sensor",
            Sensor {
                readings: plain_readings.clone(),
            },
        );
        let app = start_on(spawner, async |app| {
            let sensor = app.start(sensor, ()).await;
            let plain = app.start(plain, ()).await;

            (sensor, plain)
        })
        .await
        .er(())?;
        let control = app.clone();
        let completed = app.wait_until_closed();
        let (sensor, plain) = (*app).clone();
        let work = async {
            assert_eq!(record(&plain, 9).await.er(())?, 1);
            assert_eq!(record(&sensor, 7).await.er(())?, 1);

            if dropped {
                drop(app);
                assert!(control.wait_until_closed().now_or_never().is_none());
                control.close_now();
            } else {
                app.close_now();
            }
            ErOk::<_, ListenErr>(())
        };

        work.await?;

        let report = completed.await;
        assert!(!report.failed(), "{report}");
        assert!(cleaned.get());
        assert_eq!(*readings.borrow(), [7]);
        assert_eq!(*plain_readings.borrow(), [9]);
        assert_eq!(Rc::strong_count(&plain_readings), 1);
    }

    Ok(())
}

std::thread_local! {
    static LATEST: RefCell<Option<record::Sender<embassy::AktorLocalLatestSender<(u32,)>>>> = const { RefCell::new(None) };
    static QUEUED: RefCell<Option<AktorEmbassy<Sensor>>> = const { RefCell::new(None) };
}

struct QueueWake(AtomicBool);
impl std::task::Wake for QueueWake {
    fn wake(self: std::sync::Arc<Self>) {
        if !self.0.swap(true, Ordering::SeqCst) {
            QUEUED.with(|handle| {
                drop(record(handle.borrow().as_ref().unwrap(), 2).push());
            });
        }
    }
}

#[test]
fn queue_callbacks() -> ErTest {
    let readings = Rc::new(RefCell::new(Vec::new()));
    let state = readings.clone();
    let sensor = value("sensor", Sensor { readings: state });
    let (opening, mut driver) = manual::launch(
        local::clock::Embassy,
        async |app| app.start(sensor, ()).await,
        core::time::Duration::from_secs(5),
        |_| {},
    );
    let app = opened(opening, &mut driver).er_test()?;
    let handle = (*app).clone();

    QUEUED.with(|stored| *stored.borrow_mut() = Some(handle.clone()));

    let waker = Waker::from(std::sync::Arc::new(QueueWake(AtomicBool::new(false))));

    assert!(
        driver
            .as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );

    let mut first = record(&handle, 1).push();

    app.close_now();
    assert!(!finish(&mut driver).failed());
    assert_eq!(*readings.borrow(), [1, 2]);
    assert_eq!(first.try_take().er_test()?.er_test()?, 1);
    QUEUED.with(|stored| drop(stored.borrow_mut().take()));

    Ok(())
}

#[test]
#[allow(unsafe_code)]
fn reply_callbacks() -> ErTest {
    use core::task::{RawWaker, RawWakerVTable};

    std::thread_local! {
        static OWNER: RefCell<Option<Driver>> = const { RefCell::new(None) };
    }

    fn clone(_: *const ()) -> RawWaker {
        OWNER.with(|owner| {
            if let Some(owner) = owner.borrow_mut().as_mut() {
                assert!(
                    owner
                        .as_mut()
                        .poll(&mut Context::from_waker(Waker::noop()))
                        .is_pending()
                );
            }
        });

        RawWaker::new(core::ptr::null(), &CALLBACKS)
    }

    fn noop(_: *const ()) {}

    const CALLBACKS: RawWakerVTable = RawWakerVTable::new(clone, noop, noop, noop);

    let readings = Rc::new(RefCell::new(Vec::new()));
    let sensor = value(
        "sensor",
        Sensor {
            readings: readings.clone(),
        },
    );
    let (opening, mut driver) = manual::launch(
        local::clock::Embassy,
        async |app| app.start(sensor, ()).await,
        core::time::Duration::from_secs(5),
        |_| {},
    );
    let app = opened(opening, &mut driver).er_test()?;
    let mut reply = record(&app, 1).push();

    OWNER.with(|stored| *stored.borrow_mut() = Some(driver));

    // The null data pointer owns nothing. Cloning polls only this thread's owner.
    let waker = unsafe { Waker::from_raw(RawWaker::new(core::ptr::null(), &CALLBACKS)) };
    let result = Pin::new(&mut reply).poll(&mut Context::from_waker(&waker));

    let mut driver = OWNER.with(|stored| stored.borrow_mut().take()).unwrap();

    let Poll::Ready(result) = result else {
        panic!("completion during waker clone was lost")
    };

    assert_eq!(result.er_test()?, 1);
    app.close_now();
    assert!(!finish(&mut driver).failed());

    Ok(())
}

struct LatestWake(AtomicBool);
impl std::task::Wake for LatestWake {
    fn wake(self: std::sync::Arc<Self>) {
        if !self.0.swap(true, Ordering::SeqCst) {
            LATEST.with(|sender| sender.borrow().as_ref().unwrap().send(2));
        }
    }
}
impl Drop for LatestWake {
    fn drop(&mut self) {
        let sender = LATEST.with(|sender| sender.borrow_mut().take());
        drop(sender);
    }
}

#[derive(Er)]
struct LatestCheckErr;
async fn latest_callbacks() -> ErResult<(), LatestCheckErr> {
    let readings = Rc::new(RefCell::new(Vec::new()));
    let sensor = value(
        "sensor",
        Sensor {
            readings: readings.clone(),
        },
    );
    let (opening, mut driver) = manual::launch(
        local::clock::Embassy,
        async |app| app.start(sensor, ()).await,
        core::time::Duration::from_secs(5),
        |_| {},
    );
    let app = opened(opening, &mut driver).er(())?;
    let (sender, mut results) = record::latest(&app);

    LATEST.with(|stored| *stored.borrow_mut() = Some(sender.clone()));

    let wake = std::sync::Arc::new(LatestWake(AtomicBool::new(false)));
    let waker = Waker::from(wake.clone());

    assert!(
        driver
            .as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );

    sender.send(1);
    assert!(wake.0.load(Ordering::SeqCst));
    assert!(
        driver
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    assert_eq!(results.next().await.er(())?.er(())?, 1);
    assert_eq!(*readings.borrow(), vec![2]);

    let mut next = Box::pin(results.next());

    assert!(
        next.as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    drop(waker);
    drop(wake);
    assert!(
        next.as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    drop(next);
    drop(results);
    drop(sender);
    app.close_now();
    assert!(!finish(&mut driver).failed());

    Ok(())
}

use support::CountWake;

#[test]
fn latest_cancellation_wakes() -> ErTest {
    let readings = Rc::new(RefCell::new(Vec::new()));
    let sensor = value(
        "sensor",
        Sensor {
            readings: readings.clone(),
        },
    );
    let (opening, mut driver) = manual::launch(
        local::clock::Embassy,
        async |app| app.start(sensor, ()).await,
        core::time::Duration::from_secs(5),
        |_| {},
    );
    let app = opened(opening, &mut driver).er_test()?;
    let started = Rc::new(Signal::new());
    let release = Rc::new(Signal::new());
    let (sender, mut results) = hold(&app, started, release).latest();

    assert!(support::poll(&mut driver).is_pending());

    let wake = std::sync::Arc::new(CountWake(core::sync::atomic::AtomicUsize::new(0)));
    let waker = Waker::from(wake.clone());
    let mut next = Box::pin(results.next());

    assert!(
        next.as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    app.close_now();
    assert!(
        next.as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );

    let before = wake.0.load(Ordering::SeqCst);

    drop(driver);
    assert!(
        wake.0.load(Ordering::SeqCst) > before,
        "driver cancellation lost its wake"
    );
    assert!(
        next.as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    drop(next);
    drop(sender);

    Ok(())
}

async fn driver_cancellation() {
    let waker = core::future::poll_fn(|cx| core::task::Poll::Ready(cx.waker().clone())).await;

    for stage in 0..5 {
        let hook = Rc::new(Cell::new(false));
        let entered = hook.clone();
        let release = Rc::new(Signal::<NoopRawMutex, ()>::new());
        let held = release.clone();
        let sensor = AktorNew {
            name: "sensor".into(),
            kind: AktorKind::EmbassyLocal,
            start: aktor::AktorStart::Ready(async move || {
                if stage == 1 {
                    core::future::pending::<()>().await;
                }

                Sensor {
                    readings: Rc::new(RefCell::new(Vec::new())),
                }
            }),
            end: async move |_: Sensor| {
                if stage == 3 {
                    core::future::pending::<()>().await;
                }
            },
        };
        let (starting, mut driver) = manual::launch(
            local::clock::Embassy,
            async |app| app.start(sensor, ()).await,
            core::time::Duration::from_secs(5),
            async move |_| {
                entered.set(true);

                if stage == 4 {
                    held.wait().await;
                }
            },
        );
        if stage != 0 {
            assert!(
                driver
                    .as_mut()
                    .poll(&mut Context::from_waker(&waker))
                    .is_pending()
            );
        }

        if stage < 2 {
            drop(driver);
            assert!(matches!(starting.await, Err((AktorStartError::Failed, _))));
        } else {
            let group = starting.await.unwrap();
            if stage == 2 {
                let _reply = hold(&group, Rc::new(Signal::new()), Rc::new(Signal::new())).push();
                assert!(support::poll(&mut driver).is_pending());
            } else {
                group.close_now();
                assert!(support::poll(&mut driver).is_pending());
            }
            let mut observed = group.wait_until_closed();
            let count = std::sync::Arc::new(CountWake(core::sync::atomic::AtomicUsize::new(0)));
            let observer_waker = Waker::from(count.clone());
            assert!(
                core::pin::Pin::new(&mut observed)
                    .poll(&mut Context::from_waker(&observer_waker))
                    .is_pending()
            );
            drop(driver);
            assert!(count.0.load(Ordering::SeqCst) > 0);
            if stage == 4 {
                assert!((&mut observed).now_or_never().is_none());
                release.signal(());
            }
            let report = observed.await;
            assert_eq!(report.failed(), stage != 4, "{report}");
        }
        assert_eq!(hook.get(), stage >= 2);
    }
}

#[derive(Er)]
struct GroupedCallErr;
async fn grouped_call() -> ErResult<(), GroupedCallErr> {
    let (opening, driver) = manual::launch(
        local::clock::Embassy,
        async |app| {
            let first = app.start(value("first", 7_u32), ()).await;
            let second = app.start(value("second", 17_u32), ()).await;

            (first, second)
        },
        core::time::Duration::from_secs(5),
        |_| {},
    );
    let work = async {
        let app = opening.await.er(())?;
        let sibling = app.1.clone();
        let op = aktor::AktorOperation {
            name: "read sibling",
            caller: core::panic::Location::caller(),
        };
        let reply = AktorEmbassyRequest::new(
            &app.0,
            op,
            async move |_, ()| {
                AktorEmbassyRequest::new(&sibling, op, async |value, ()| *value, ()).await
            },
            (),
        )
        .push();
        assert_eq!(reply.await, 17);
        app.close_now();
        ErOk::<_, GroupedCallErr>(())
    };
    let (report, result) = futures_util::future::join(driver, work).await;
    result?;

    report.er(())?.into_result().er(())?;

    Ok(())
}

#[derive(Er)]
struct SpawnDriverErr;
fn spawn_driver(
    spawner: Spawner,
    driver: LocalFuture<'static, ()>,
) -> Result<(), (SpawnDriverErr, String)> {
    spawner.spawn(setup_driver(driver).er(())?);
    Ok(())
}

#[derive(Er)]
struct SetupCheckErr;
async fn setups(spawner: Spawner) -> ErResult<(), SetupCheckErr> {
    let events = Rc::new(RefCell::new(Vec::new()));
    let before = events.clone();
    let after = events.clone();
    let ended = Rc::new(Cell::new(false));
    let cleaned = ended.clone();
    let tick: Gate = Rc::new(Signal::new());
    let interval = tick.clone();
    let first = AktorNew {
        name: "local readings".into(),
        kind: AktorKind::EmbassyLocal,
        start: aktor::AktorStart::Ready(async || Sensor {
            readings: Rc::new(RefCell::new(Vec::new())),
        }),
        end: async move |_: Sensor| {
            cleaned.set(true);
        },
    }
    .hooks(AktorHooks {
        intervals: vec![AktorInterval::new(
            core::time::Duration::from_millis(1),
            async move |_: &mut Sensor| {
                interval.signal(());
            },
        )],
        before_each: move |_: &mut Sensor, op: AktorOperation| {
            if op.name == record::NAME {
                before.borrow_mut().push("before");
            }
        },
        after_each: move |_: &mut Sensor, op: AktorOperation| {
            if op.name == record::NAME {
                after.borrow_mut().push("after");
            }
        },
    });

    let second_tick: Gate = Rc::new(Signal::new());
    let signal = second_tick.clone();
    let second = AktorNew {
        name: "another sensor".into(),
        kind: AktorKind::EmbassyLocal,
        start: aktor::AktorStart::Ready(async || Sensor {
            readings: Rc::new(RefCell::new(Vec::new())),
        }),
        end: (),
    }
    .hooks(AktorHooks {
        intervals: vec![AktorInterval::new(
            core::time::Duration::from_millis(1),
            async move |_: &mut Sensor| signal.signal(()),
        )],
        ..AktorHooks::NONE
    });

    let submitted = Rc::new(Cell::new(0));
    let count = submitted.clone();
    let app = aktor_main(AktorLocalMainSetup {
        clock: local::clock::Embassy,
        spawn: move |driver| {
            count.set(count.get() + 1);
            spawn_driver(spawner, driver)
        },
        start: async |app| {
            let first = app.start(first, ()).await;
            let second = app.start(second, ()).await;

            (first, second)
        },
        on_close: |_| {},
        grace: core::time::Duration::from_secs(5),
    })
    .await
    .er(())?;

    assert_eq!(record(&app.0, 85).await.er(())?, 1);
    assert_eq!(*events.borrow(), ["before", "after"]);
    assert!(matches!(
        record(&app.0, 0).await,
        Err((SensorError { value: 0 }, _))
    ));

    let (input, mut output) = record::latest(&app.0);

    input.send(1);
    input.send(2);
    assert_eq!(output.next().await.er(())?.er(())?, 2);
    assert_eq!(record_many(&app.1, [1, 2]).await.er(())?, 2);
    tick.wait().await;
    second_tick.wait().await;
    assert_eq!(submitted.get(), 1);

    let report = app.close_now().await;

    assert!(!report.failed(), "{report}");
    assert!(ended.get());
    assert!(output.next().await.is_none());

    let started = aktor_main(AktorLocalMainSetup {
        clock: local::clock::Embassy,
        spawn: |_| Err(((), String::from("driver rejected"))),
        start: boot,
        on_close: |_| {},
        grace: core::time::Duration::from_secs(5),
    });
    let (error, _) = started.await.err().unwrap();
    assert!(matches!(error, aktor::AktorStartError::Failed));

    Ok(())
}
