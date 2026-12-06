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
// aktor's own test helpers, some are gated on aktor features this crate doesn't have.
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

        setups(spawner).await?;

        calls(spawner).await?;

        grouped_call().await?;

        listening(spawner).await?;

        grouped().await?;
        ErTest::Ok(())
    };
    *finished.borrow_mut() = Some(work.await);
}

async fn calls(spawner: Spawner) -> ErTest {
    let values = Rc::new(RefCell::new(Vec::new()));
    let readings = values.clone();
    let cleaned = Rc::new(Cell::new(false));
    let cleanup = cleaned.clone();
    let (app, _) = aktor_start(AktorSetup {
        actors: AktorNew {
            name: "sensor".into(),
            kind: AktorKind::EmbassyLocal(move |future| {
                spawner.spawn(setup_driver(future).er(())?);
                Ok::<(), (crate::SpawnDriverErr, String)>(())
            }),
            start: aktor::AktorStart::Ready(async move || {
                Timer::after_millis(1).await;
                Sensor { readings }
            }),
            end: async move |_: Sensor| {
                Timer::after_millis(1).await;
                cleanup.set(true);
            },
            hooks: AktorHooks::NONE,
            capacity: 2,
        },
        on_close: |_| {},
        grace: core::time::Duration::from_secs(5),
    })
    .await
    .er_test()?;

    // This task doesn't yield until the loop below, so the actor hasn't run the call yet.
    let mut request = record(&app, 1).into_future();

    assert!(
        Pin::new(&mut request)
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );

    let mut reply = request.send().await;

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

    assert_eq!(reply.try_take().er_test()?.er_test()?, 1);
    assert!(reply.try_take().is_none());

    let mut consumed = record(&app, 0).into_future();

    er_assert_err!((&mut consumed).await, SensorError { value: 0 });
    assert!(
        std::panic::AssertUnwindSafe(consumed.send())
            .catch_unwind()
            .await
            .is_err()
    );

    let started = Rc::new(Signal::new());
    let release = Rc::new(Signal::new());
    let first = hold(&app, started.clone(), release.clone()).send().await;

    started.wait().await;

    drop(record(&app, 2).send().await);

    let second = record(&app, 3).send().await;
    assert!(record(&app, 4).send().now_or_never().is_none());

    // Queued calls still get served, main closes in its own turn.
    let closing = app.close_now();
    release.signal(());
    first.await.er_test()?;
    second.await.er_test()?;

    let report = closing.await;
    assert!(!report.failed(), "{report}");
    assert!(cleaned.get());
    assert_eq!(*values.borrow(), vec![1, 1, 2, 3]);

    Ok(())
}

type Driver = LocalFuture<'static, Option<aktor::AktorShutdownReport>>;

/// Opens on a driver the test polls by hand, so the actor runs with the test's own wakers.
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

fn member_kind() -> AktorKind::EmbassyLocal {
    AktorKind::EmbassyLocal(|_| Err(((), String::from("group driver already running"))))
}

fn value<S: 'static>(
    name: &str,
    state: S,
) -> impl embassy::AktorDefinition<embassy::Handle<S, ()>> {
    AktorNew {
        name: name.into(),
        kind: member_kind(),
        start: aktor::AktorStart::Ready(async move || state),
        end: (),
        hooks: AktorHooks::NONE,
        capacity: 1,
    }
}

#[derive(Er)]
struct GroupedErr;
async fn grouped() -> ErResult<(), GroupedErr> {
    let readings = Rc::new(RefCell::new(Vec::new()));
    let values = readings.clone();
    let cleaned = Rc::new(Cell::new(false));
    let cleanup = cleaned.clone();

    let (opening, closing) = manual::launch(
        AktorNew {
            name: "sensor".into(),
            kind: member_kind(),
            start: aktor::AktorStart::Ready(async move || Sensor { readings: values }),
            end: move |_: Sensor| cleanup.set(true),
            hooks: AktorHooks::NONE,
            capacity: 2,
        },
        core::time::Duration::from_secs(5),
        async |_| (),
    );
    let work = async {
        let (group, _) = opening.await.er(())?;
        let sensor = group.1.clone();
        let output = async {
            let (search, mut found) = local_search(&sensor, Rc::<str>::from("kat")).latest();

            search.send(Rc::<str>::from("katten"));
            assert_eq!(found.next().await.as_deref(), Some("katten"));
            drop(search);
            drop(found);

            let (sender, mut results) = record::latest(&sensor);

            sender.send(7);
            sender.send(8);
            drop(sender);
            assert_eq!(results.next().await.er(())?.er(())?, 1);
            assert!(results.next().await.is_none());
            assert_eq!(record(&sensor, 9).await.er(())?, 2);
            ErOk::<_, GroupedErr>(17)
        }
        .await;

        group.close_now();
        output
    };
    let (report, output) = futures_util::future::join(closing, work).await;
    let report = report.unwrap();

    assert!(!report.failed(), "{report}");
    assert_eq!(output?, 17);
    assert_eq!(*readings.borrow(), vec![8, 9]);
    assert!(cleaned.get());

    let (opening, closing) = manual::launch(
        AktorNew {
            name: "failed sensor".into(),
            kind: member_kind(),
            start: aktor::AktorStart::Try(async || {
                Err::<Sensor, _>(((), String::from("could not open sensor")))
            }),
            end: (),
            hooks: AktorHooks::NONE,
            capacity: 2,
        },
        core::time::Duration::from_secs(5),
        async |_| (),
    );
    let (report, result) = futures_util::future::join(closing, opening).await;
    let (error, failure) = result.err().expect("failed initializer returned a handle");
    assert!(matches!(error, AktorStartError::Initializer { .. }));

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
        let (actors, _) = aktor_start(AktorSetup {
            actors: (
                AktorKind::Local::<local::clock::Embassy, _, _>(move |future| {
                    spawner.spawn(setup_driver(future).er(())?);
                    Ok::<(), (crate::SpawnDriverErr, String)>(())
                }),
                AktorNew {
                    name: "sensor".into(),
                    kind: member_kind(),
                    start: aktor::AktorStart::Ready(async move || Sensor { readings: values }),
                    end: move |_: Sensor| cleanup.set(true),
                    hooks: AktorHooks::NONE,
                    capacity: 2,
                },
                value(
                    "plain sensor",
                    Sensor {
                        readings: plain_readings.clone(),
                    },
                ),
            ),
            grace: core::time::Duration::from_secs(5),
            on_close: |_| {},
        })
        .await
        .er(())?;
        let control = actors.clone();
        let completed = actors.wait_until_closed();
        let sensor = actors.1.clone();
        let plain = actors.2.clone();
        let work = async {
            assert_eq!(record(&plain, 9).await.er(())?, 1);
            assert_eq!(record(&sensor, 7).await.er(())?, 1);

            if dropped {
                drop(actors);
                assert!(control.wait_until_closed().now_or_never().is_none());
                control.close_now();
            } else {
                actors.close_now();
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
    static LATEST: RefCell<Option<record::Sender<embassy::LatestSender<(u32,)>>>> = const { RefCell::new(None) };
    static QUEUED: RefCell<Option<embassy::Handle<Sensor>>> = const { RefCell::new(None) };
}

struct QueueWake(AtomicBool);
impl std::task::Wake for QueueWake {
    fn wake(self: std::sync::Arc<Self>) {
        if !self.0.swap(true, Ordering::SeqCst) {
            QUEUED.with(|handle| {
                drop(
                    record(handle.borrow().as_ref().unwrap(), 2)
                        .send()
                        .now_or_never()
                        .unwrap(),
                );
            });
        }
    }
}

#[test]
fn queue_callbacks() -> ErTest {
    let readings = Rc::new(RefCell::new(Vec::new()));
    let state = readings.clone();
    let (opening, mut driver) = manual::launch(
        AktorNew {
            name: "sensor".into(),
            kind: member_kind(),
            start: aktor::AktorStart::Ready(async move || Sensor { readings: state }),
            end: (),
            hooks: AktorHooks::NONE,
            capacity: 2,
        },
        core::time::Duration::from_secs(5),
        |_| {},
    );
    let (app, _) = opened(opening, &mut driver).er_test()?;
    let handle = app.1.clone();

    QUEUED.with(|stored| *stored.borrow_mut() = Some(handle.clone()));

    let waker = Waker::from(std::sync::Arc::new(QueueWake(AtomicBool::new(false))));

    assert!(
        driver
            .as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );

    let mut first = record(&handle, 1).send().now_or_never().er_test()?;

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
    let (opening, mut driver) = manual::launch(
        value(
            "sensor",
            Sensor {
                readings: readings.clone(),
            },
        ),
        core::time::Duration::from_secs(5),
        |_| {},
    );
    let (app, _) = opened(opening, &mut driver).er_test()?;
    let mut reply = record(&app.1, 1).send().now_or_never().er_test()?;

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
    let (opening, mut driver) = manual::launch(
        value(
            "sensor",
            Sensor {
                readings: readings.clone(),
            },
        ),
        core::time::Duration::from_secs(5),
        |_| {},
    );
    let (app, _) = opened(opening, &mut driver).er(())?;
    let (sender, mut results) = record::latest(&app.1);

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
    let (opening, mut driver) = manual::launch(
        value(
            "sensor",
            Sensor {
                readings: readings.clone(),
            },
        ),
        core::time::Duration::from_secs(5),
        |_| {},
    );
    let (app, _) = opened(opening, &mut driver).er_test()?;
    let started = Rc::new(Signal::new());
    let release = Rc::new(Signal::new());
    let (sender, mut results) = hold(&app.1, started, release).latest();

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
    // The lost input never answers, like a native session.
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
        let (starting, mut driver) = manual::launch(
            AktorNew {
                name: "sensor".into(),
                kind: member_kind(),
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
                hooks: AktorHooks::NONE,
                capacity: 2,
            },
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
            assert!(starting.await.is_err());
        } else {
            let (group, _) = starting.await.unwrap();
            if stage == 2 {
                let _reply = hold(&group.1, Rc::new(Signal::new()), Rc::new(Signal::new()))
                    .send()
                    .await;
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

async fn grouped_call() -> ErTest {
    let (opening, driver) = manual::launch(
        (value("first", 7_u32), value("second", 17_u32)),
        core::time::Duration::from_secs(5),
        |_| {},
    );
    let work = async {
        let (app, _) = opening.await.er_test()?;
        let sibling = app.1.1.clone();
        let op = aktor::operation::Operation {
            name: "read sibling",
            caller: core::panic::Location::caller(),
        };
        let reply = embassy::Request::new(
            &app.1.0,
            op,
            async move |_, ()| {
                embassy::Request::new(&sibling, op, async |value, ()| *value, ()).await
            },
            (),
        )
        .send()
        .await;
        assert_eq!(reply.await, 17);
        app.close_now();
        ErTest::Ok(())
    };
    let (report, result) = futures_util::future::join(driver, work).await;
    result?;

    assert!(!report.unwrap().failed());

    Ok(())
}

#[embassy_executor::task(pool_size = 2)]
async fn setup_driver(driver: LocalFuture<'static, ()>) {
    driver.await;
}

#[derive(Er)]
struct SetupCheckErr;
async fn setups(spawner: Spawner) -> ErResult<(), SetupCheckErr> {
    let events = Rc::new(Cell::new(0));
    let before = events.clone();
    let after = events.clone();
    let ended = Rc::new(Cell::new(false));
    let cleaned = ended.clone();
    let tick: Gate = Rc::new(Signal::new());
    let interval = tick.clone();
    let first = AktorNew {
        name: "local readings".into(),
        kind: AktorKind::EmbassyLocal(move |future| {
            let task = setup_driver(future).er(())?;

            spawner.spawn(task);
            Ok::<(), (crate::SpawnDriverErr, String)>(())
        }),
        start: aktor::AktorStart::Ready(async || Sensor {
            readings: Rc::new(RefCell::new(Vec::new())),
        }),
        end: async move |_: Sensor| {
            cleaned.set(true);
        },
        hooks: AktorHooks {
            intervals: vec![AktorInterval::new(
                core::time::Duration::from_millis(1),
                async move |_: &mut Sensor| {
                    interval.signal(());
                },
            )],
            before_each: move |_: &mut Sensor, _: aktor::operation::Operation| {
                before.set(before.get() + 1);
            },
            after_each: move |_: &mut Sensor, _: aktor::operation::Operation| {
                after.set(after.get() + 1);
            },
        },
        capacity: 32,
    };

    let second = AktorNew {
        name: "another sensor".into(),
        kind: AktorKind::EmbassyLocal(|_| Err(((), String::from("second driver must not start")))),
        start: aktor::AktorStart::Ready(async || Sensor {
            readings: Rc::new(RefCell::new(Vec::new())),
        }),
        end: (),
        hooks: AktorHooks::NONE,
        capacity: 32,
    };

    let actors = aktor_start(AktorSetup {
        actors: (first, second),
        on_close: |_| {},
        grace: core::time::Duration::from_secs(5),
    });
    let (actors, _) = actors.await.unwrap();

    assert_eq!(record(&actors.0, 85).await.er(())?, 1);
    assert!(matches!(
        record(&actors.0, 0).await,
        Err((SensorError { value: 0 }, _))
    ));

    let (input, mut output) = record::latest(&actors.0);

    input.send(1);
    input.send(2);
    assert_eq!(output.next().await.er(())?.er(())?, 2);
    assert_eq!(record_many(&actors.1, [1, 2]).await.er(())?, 2);
    tick.wait().await;
    assert_eq!(events.get() % 2, 0);

    let report = actors.close_now().await;

    assert!(!report.failed(), "{report}");
    assert!(ended.get());
    assert!(output.next().await.is_none());
    let never = || AktorNew {
        name: "unpolled".into(),
        kind: AktorKind::EmbassyLocal(|_| Err(((), String::from("must not spawn")))),
        start: aktor::AktorStart::Ready(async || 85_u32),
        end: (),
        hooks: AktorHooks::NONE,
        capacity: 32,
    };

    let started = aktor_start(AktorSetup {
        actors: never(),
        on_close: |_| {},
        grace: core::time::Duration::from_secs(5),
    });
    let (error, _) = started.await.err().unwrap();
    assert!(matches!(error, aktor::AktorStartError::Failed));

    let actors = aktor_start(AktorSetup {
        actors: sensor_setup(spawner),
        on_close: |_| {},
        grace: core::time::Duration::from_secs(5),
    });
    let (actors, _) = actors.await.unwrap();

    assert_eq!(record(&actors, 85).await.er(())?, 1);
    assert!(!actors.close_now().await.failed());

    Ok(())
}
