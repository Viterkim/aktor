extern crate std;

use super::*;
use aktor::message::LocalFuture;
use alloc::{boxed::Box, string::String, vec};
use core::{
    cell::Cell,
    future::Future,
    pin::Pin,
    sync::atomic::{AtomicBool, AtomicU32, Ordering},
    task::{Context, Poll, Waker},
};
use embassy_executor::{Executor, Spawner};
use futures_util::FutureExt;
use std::sync::Arc;
use support::CountWake;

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

        turns(spawner).await?;

        calls(spawner).await?;

        grouped_call().await?;

        dropped_app(spawner).await?;

        slow_on_close(spawner).await?;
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
            failure_ids: core::num::NonZeroU128::MIN,
            on_failure: |(_, report)| std::eprintln!("{report}"),
            clock: local::clock::Embassy,
            spawn: move |driver| spawner.spawn(single_driver(driver).unwrap()),
            start: async |_| Err::<(), _>(((), String::from("sensor unavailable"))),
            on_close: |_| {},
            grace: core::time::Duration::from_secs(5),
        });

        assert!(matches!(
            started.await,
            Err((AktorStartError::Failed(()), _))
        ));
    }
}

async fn slow_on_close(spawner: Spawner) -> ErTest {
    static TOLD: AtomicBool = AtomicBool::new(false);

    let app = aktor_main(AktorLocalMainSetup {
        failure_ids: core::num::NonZeroU128::MIN,
        on_failure: |(_, report)| TOLD.store(report.contains("deadline"), Ordering::Relaxed),
        clock: local::clock::Embassy,
        spawn: move |driver| spawn_driver(spawner, driver),
        start: async |_| {},
        on_close: async |_| core::future::pending::<()>().await,
        grace: core::time::Duration::from_millis(1),
    })
    .await
    .er_test()?;

    app.close_now().await.er_test()?;
    assert!(TOLD.load(Ordering::Relaxed));
    Ok(())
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
        failure_ids: core::num::NonZeroU128::MIN,
        on_failure: |(_, report)| std::eprintln!("{report}"),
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
        kind: AktorKind::EmbassyLocal {
            stuck: aktor::AktorStuck::Cancel,
        },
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

    let count = Arc::new(CountWake::default());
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

    closing.await.er(())?;
    assert!(cleaned.get());
    assert_eq!(*values.borrow(), vec![1, 1, 3]);

    Ok(())
}

type Driver = LocalFuture<'static, Option<AktorClosed>>;

fn open_sensor(
    readings: Rc<RefCell<Vec<u32>>>,
) -> (Started<AktorEmbassy<Sensor>, Infallible>, Driver) {
    let sensor = value("sensor", Sensor { readings });
    let (mut opening, mut driver) = manual::launch(
        local::clock::Embassy,
        async |app| app.start(sensor, ()).await,
        core::time::Duration::from_secs(5),
        |_| {},
        core::num::NonZeroU128::MIN,
    );

    for _ in 0..64 {
        if let Poll::Ready(opened) = support::poll(&mut opening) {
            return (opened, driver);
        }

        assert!(support::poll(&mut driver).is_pending());
    }

    panic!("startup did not finish")
}

fn finish(driver: &mut Driver) -> AktorClosed {
    for _ in 0..64 {
        if let Poll::Ready(closed) = support::poll(&mut *driver) {
            return closed.expect("closed without a report");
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
        kind: AktorKind::EmbassyLocal {
            stuck: aktor::AktorStuck::Cancel,
        },
        start: aktor::AktorStart::Ready(async move || state),
        end: (),
    }
}

#[derive(Er)]
struct DroppedAppErr;
async fn dropped_app(spawner: Spawner) -> ErResult<(), DroppedAppErr> {
    let readings = Rc::new(RefCell::new(Vec::new()));
    let sensor = value(
        "sensor",
        Sensor {
            readings: readings.clone(),
        },
    );
    let app = start_on(spawner, async |app| app.start(sensor, ()).await)
        .await
        .er(())?;
    let control = app.clone();

    drop(app);
    assert!(control.closed().now_or_never().is_none());

    control.close_now().await.er(())?;
    assert_eq!(Rc::strong_count(&readings), 1);
    Ok(())
}

std::thread_local! {
    static LATEST: RefCell<Option<aktor::AktorLatestOf<record, aktor::AktorLocalLatestSender<(u32,)>>>> = const { RefCell::new(None) };
    static QUEUED: RefCell<Option<AktorEmbassy<Sensor>>> = const { RefCell::new(None) };
}

struct QueueWake(AtomicBool);
impl std::task::Wake for QueueWake {
    fn wake(self: Arc<Self>) {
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
    let (app, mut driver) = open_sensor(readings.clone());
    let app = app.er_test()?;

    QUEUED.with(|stored| *stored.borrow_mut() = Some((*app).clone()));

    let waker = Waker::from(Arc::new(QueueWake(AtomicBool::new(false))));

    assert!(
        driver
            .as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );

    let mut first = record(&app, 1).push();

    app.close_now();
    finish(&mut driver).er_test()?;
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
                assert!(support::poll(owner).is_pending());
            }
        });

        RawWaker::new(core::ptr::null(), &CALLBACKS)
    }

    fn noop(_: *const ()) {}

    const CALLBACKS: RawWakerVTable = RawWakerVTable::new(clone, noop, noop, noop);

    let (app, driver) = open_sensor(Rc::default());
    let app = app.er_test()?;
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
    finish(&mut driver).er_test()?;

    Ok(())
}

struct LatestWake(AtomicBool);
impl std::task::Wake for LatestWake {
    fn wake(self: Arc<Self>) {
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
    let (app, mut driver) = open_sensor(readings.clone());
    let app = app.er(())?;
    let (sender, mut results) = record::latest(&app);

    LATEST.with(|stored| *stored.borrow_mut() = Some(sender.clone()));

    let wake = Arc::new(LatestWake(AtomicBool::new(false)));
    let waker = Waker::from(wake.clone());

    assert!(
        driver
            .as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );

    sender.send(1);
    assert!(wake.0.load(Ordering::SeqCst));
    assert!(support::poll(&mut driver).is_pending());
    assert_eq!(results.next().await.er_flat().er(())?, 1);
    assert_eq!(*readings.borrow(), vec![2]);

    let mut next = Box::pin(results.next());

    assert!(
        next.as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    drop(waker);
    drop(wake);
    assert!(support::poll(&mut next).is_pending());
    drop(next);
    drop(results);
    drop(sender);
    app.close_now();
    finish(&mut driver).er(())
}

#[test]
fn latest_cancellation_wakes() -> ErTest {
    let (app, mut driver) = open_sensor(Rc::default());
    let app = app.er_test()?;
    let started = Rc::new(Signal::new());
    let release = Rc::new(Signal::new());
    let (sender, mut results) = hold(&app, started, release).latest();

    assert!(support::poll(&mut driver).is_pending());

    let wake = Arc::new(CountWake::default());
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
            kind: AktorKind::EmbassyLocal {
                stuck: aktor::AktorStuck::Cancel,
            },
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
            core::num::NonZeroU128::MIN,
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
            assert!(matches!(starting.await, Err((AktorStartError::Crashed, _))));
        } else {
            let group = starting.await.unwrap();
            if stage == 2 {
                let _reply = hold(&group, Rc::new(Signal::new()), Rc::new(Signal::new())).push();
                assert!(support::poll(&mut driver).is_pending());
            } else {
                group.close_now();
                assert!(support::poll(&mut driver).is_pending());
            }
            let mut observed = group.closed();
            let count = Arc::new(CountWake::default());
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
            let closed = observed.await;
            assert_eq!(closed.is_err(), stage != 4, "{closed:?}");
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
        core::num::NonZeroU128::MIN,
    );
    let work = async {
        let app = opening.await.er(())?;
        let sibling = app.1.clone();
        let op = aktor::AktorOperation {
            name: "read sibling",
            caller: core::panic::Location::caller(),
        };
        let reply = AktorLocalRequest::new(
            &app.0,
            op,
            async move |_, ()| {
                AktorLocalRequest::new(&sibling, op, async |value, ()| *value, ()).await
            },
            (),
        )
        .push();
        assert_eq!(reply.await, 17);
        app.close_now();
        ErOk::<_, GroupedCallErr>(())
    };
    let (closed, result) = futures_util::future::join(driver, work).await;
    result?;

    closed.er_flat().er(())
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

static TURNS: AtomicU32 = AtomicU32::new(0);

// With std in the build an `AktorInstant` is std's, on a board it's Embassy's.
fn in_a_moment<Duration: From<embassy_time::Duration>>() -> AktorInstant
where
    AktorInstant: core::ops::Add<Duration, Output = AktorInstant>,
{
    AktorInstant::now() + embassy_time::Duration::from_millis(1).into()
}

fn three_turns(turns: &mut u32) -> AktorNext {
    *turns += 1;
    TURNS.store(*turns, Ordering::SeqCst);

    match *turns {
        1 => AktorNext::At(in_a_moment()),
        2 => AktorNext::Now,
        _ => AktorNext::AfterCall,
    }
}

async fn turns(spawner: Spawner) -> ErResult<(), SetupCheckErr> {
    macro_rules! check {
        ($kind:expr) => {{
            TURNS.store(0, Ordering::SeqCst);
            let actor = AktorNew {
                name: "turns".into(),
                kind: $kind,
                start: AktorStart::Ready(async || 0),
                end: (),
            }
            .hooks(AktorHooks {
                turn: Some(three_turns),
                ..AktorHooks::NONE
            });
            let app = start_on(spawner, async |app| app.start(actor, ()).await)
                .await
                .er(())?;

            while TURNS.load(Ordering::SeqCst) < 3 {
                embassy_time::Timer::after_millis(1).await;
            }
            app.close_now().await.er(())?;
        }};
    }

    check!(AktorKind::EmbassyLocal {
        stuck: AktorStuck::Cancel,
    });
    check!(AktorKind::EmbassyCrossCore {
        stuck: AktorStuck::Cancel,
    });
    Ok(())
}

#[derive(Er)]
struct SetupCheckErr;
async fn setups(spawner: Spawner) -> ErResult<(), SetupCheckErr> {
    let [(first, tick), (second, second_tick)] = ["local readings", "another sensor"].map(|name| {
        let tick = Gate::default();
        let signal = tick.clone();
        let sensor = AktorNew {
            name: name.into(),
            kind: AktorKind::EmbassyLocal {
                stuck: AktorStuck::Cancel,
            },
            start: AktorStart::Ready(async || Sensor {
                readings: Rc::default(),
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

        (sensor, tick)
    });

    let submitted = Rc::new(Cell::new(0));
    let count = submitted.clone();
    let app = aktor_main(AktorLocalMainSetup {
        failure_ids: core::num::NonZeroU128::MIN,
        on_failure: |(_, report)| std::eprintln!("{report}"),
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

    let (input, mut output) = record::latest(&app.0);

    input.send(1);
    input.send(2);
    assert_eq!(output.next().await.er_flat().er(())?, 1);

    tick.wait().await;
    second_tick.wait().await;
    assert_eq!(submitted.get(), 1);

    app.close_now().await.er(())?;
    assert!(output.next().await.is_none());

    let started = aktor_main(AktorLocalMainSetup {
        failure_ids: core::num::NonZeroU128::MIN,
        on_failure: |(_, report)| std::eprintln!("{report}"),
        clock: local::clock::Embassy,
        spawn: |_| Err(((), String::from("driver rejected"))),
        start: boot,
        on_close: |_| {},
        grace: core::time::Duration::from_secs(5),
    });
    let (error, _) = started.await.err().unwrap();
    assert!(matches!(error, aktor::AktorStartError::NeverRan));

    Ok(())
}
