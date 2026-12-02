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
use futures_util::{FutureExt, future::select};

mod cross_core;
#[path = "../../../aktor/tests/support/local_group.rs"]
mod manual;
// aktor's own test helpers, some are gated on aktor features this crate doesn't have.
#[allow(unexpected_cfgs)]
#[path = "../../../aktor/tests/support/mod.rs"]
pub mod support;

type ExerciseResult = Rc<RefCell<Option<ErTest>>>;

type Gate = Rc<Signal<NoopRawMutex, ()>>;
type Owner = embassy::Owner<Sensor, &'static str>;

#[embassy_executor::task(pool_size = 2)]
async fn run_owner(
    owner: Owner,
    readings: Rc<RefCell<Vec<u32>>>,
    cleaned: Rc<Cell<bool>>,
    cancel: Option<Gate>,
) {
    let run = owner.run_with(
        async move || {
            let state = Sensor { readings };

            Timer::after_millis(1).await;

            Ok(state)
        },
        async move |state| {
            Timer::after_millis(1).await;
            cleaned.set(true);
            drop(state);

            Ok(())
        },
    );

    if let Some(cancel) = cancel {
        if let futures_util::future::Either::Left((result, _)) =
            select(Box::pin(run), Box::pin(cancel.wait())).await
        {
            result.unwrap();
        }
    } else {
        run.await.unwrap();
    }
}

#[embassy_executor::task]
async fn exercise(spawner: Spawner, finished: ExerciseResult) {
    let work = async {
        cross_core::check(spawner).await?;

        latest_callbacks().await?;

        driver_cancellation().await;

        setups(spawner).await?;

        for close_first in [false, true] {
            let (sensor, owner) =
                aktor::local::channel::<Sensor, &'static str, aktor::local::clock::Embassy>(2)
                    .unwrap();
            let mut request = record(&sensor, 1).into_future();

            assert!(
                Pin::new(&mut request)
                    .poll(&mut Context::from_waker(Waker::noop()))
                    .is_pending()
            );

            if close_first {
                drop(sensor.shutdown());
            }

            let mut reply = request.send().await.unwrap();

            assert!(reply.try_take().is_none());

            let count = std::sync::Arc::new(CountWake(core::sync::atomic::AtomicUsize::new(0)));
            let waker = Waker::from(count.clone());

            assert!(
                Pin::new(&mut reply)
                    .poll(&mut Context::from_waker(&waker))
                    .is_pending()
            );
            assert!(reply.try_take().is_none());

            let completion = sensor.shutdown();

            owner
                .run(
                    Sensor {
                        readings: Rc::new(RefCell::new(Vec::new())),
                    },
                    async |_| Ok(()),
                )
                .await
                .unwrap();

            assert!(
                count.0.load(Ordering::Relaxed) > 0,
                "try_take replaced the local reply waker"
            );
            assert_eq!(reply.try_take().er_test()?.er_test()?.er_test()?, 1);
            assert!(reply.try_take().is_none());
            (&completion).await.unwrap();
        }

        let values = Rc::new(RefCell::new(Vec::new()));
        let cleaned = Rc::new(Cell::new(false));
        let (sensor, owner) =
            aktor::local::channel::<Sensor, &'static str, aktor::local::clock::Embassy>(2).unwrap();

        let opening = owner.startup();
        spawner.spawn(run_owner(owner, values.clone(), cleaned.clone(), None).unwrap());
        opening.await.unwrap();

        let mut consumed = record(&sensor, 0).into_future();

        er_assert_err!((&mut consumed).await.er_test()?, SensorError { value: 0 });
        assert!(
            std::panic::AssertUnwindSafe(consumed.send())
                .catch_unwind()
                .await
                .is_err()
        );

        let weak = sensor.downgrade();

        drop(weak.upgrade().unwrap());

        let handle = sensor.clone();
        let started = Rc::new(Signal::new());
        let release = Rc::new(Signal::new());

        let first = hold(&handle, started.clone(), release.clone())
            .send()
            .await
            .unwrap();

        started.wait().await;

        drop(record(&sensor, 2).send().await.unwrap());

        let second = record(&sensor, 3).send().await.unwrap();
        assert!(record(&sensor, 4).send().now_or_never().is_none());

        let completion = sensor.shutdown();

        assert!(weak.upgrade().is_none());
        assert!(
            core::future::IntoFuture::into_future(&completion)
                .now_or_never()
                .is_none()
        );

        let observer = completion.clone();

        assert_eq!(
            er_assert_err!(record(&sensor, 5).send().await).0,
            aktor::local::AktorDeliveryError
        );

        release.signal(());
        first.await.er_test()?.er_test()?;
        second.await.er_test()?.er_test()?;
        (&completion).await.unwrap();
        observer.await.unwrap();
        completion.await.unwrap();

        assert!(cleaned.get());
        assert_eq!(*values.borrow(), vec![1, 2, 3]);

        let (sensor, owner) =
            aktor::local::channel::<Sensor, &'static str, aktor::local::clock::Embassy>(2).unwrap();
        let opening = owner.startup();
        let answer = record(&sensor, 1).send().await.unwrap();
        let completion = owner.completion();

        er_assert_err!(
            owner
                .run_with(async || Err(("setup", "setup".into())), async |_| Ok(()))
                .await
        );

        assert_eq!(
            er_assert_err!(answer.await).0,
            aktor::local::AktorDeliveryError
        );

        let (first_error, _) = er_assert_err!((&completion).await);

        assert!(matches!(
            &*first_error.cause,
            embassy::OwnerError::Setup("setup")
        ));
        er_assert_err!(opening.await, embassy::OwnerError::Setup(()));

        let (sensor, owner) =
            aktor::local::channel::<Sensor, &'static str, aktor::local::clock::Embassy>(2).unwrap();
        let reply = record(&sensor, 4).send().await.unwrap();
        let (input, mut output) = record(&sensor, 5).latest();
        let completion = owner.completion();
        drop(sensor.shutdown());

        er_assert_err!(
            owner
                .run(
                    Sensor {
                        readings: Rc::new(RefCell::new(Vec::new())),
                    },
                    async |_| Err(("cleanup", "cleanup".into())),
                )
                .await
        );

        assert!(matches!(
            &*er_assert_err!((&completion).await).0.cause,
            embassy::OwnerError::Cleanup("cleanup")
        ));
        assert_eq!(reply.await.er_test()?.er_test()?, 1);
        assert_eq!(output.next().await.er_test()?.er_test()?.er_test()?, 2);
        er_assert_err!(
            output.next().await.er_test()?,
            aktor::local::AktorDeliveryError
        );
        assert!(output.next().await.is_none());
        drop(input);

        let (sensor, owner) =
            aktor::local::channel::<Sensor, &'static str, aktor::local::clock::Embassy>(2).unwrap();
        let readings = Rc::new(RefCell::new(Vec::new()));
        let cleaned = Rc::new(Cell::new(false));
        let cancel = Rc::new(Signal::new());

        spawner.spawn(run_owner(owner, readings, cleaned.clone(), Some(cancel.clone())).unwrap());

        let started = Rc::new(Signal::new());
        let release = Rc::new(Signal::new());
        let running = hold(&sensor, started.clone(), release)
            .send()
            .await
            .unwrap();

        started.wait().await;

        let queued = record(&sensor, 2).send().await.unwrap();

        cancel.signal(());

        assert_eq!(
            er_assert_err!(running.await).0,
            aktor::local::AktorDeliveryError
        );
        assert_eq!(
            er_assert_err!(queued.await).0,
            aktor::local::AktorDeliveryError
        );
        assert!(matches!(
            *er_assert_err!(sensor.completion().await).0.cause,
            embassy::OwnerError::Cancelled
        ));
        assert!(!cleaned.get());

        let (sensor, owner) =
            aktor::local::channel::<Sensor, &'static str, aktor::local::clock::Embassy>(2).unwrap();

        spawner.spawn(sensor_owner(owner).unwrap());

        er_assert_err!(
            record(&sensor, 0).await.er_test()?,
            SensorError { value: 0 }
        );
        assert_eq!(record_many(&sensor, [4, 5]).await.er_test()?.er_test()?, 2);

        let reply = record(&sensor, 9).send().await.unwrap();
        let completion = sensor.completion();

        drop(sensor);

        assert_eq!(reply.await.er_test()?.er_test()?, 3);
        (&completion).await.unwrap();

        grouped_call().await?;

        listening(spawner).await?;

        grouped().await?;
        ErTest::Ok(())
    };
    *finished.borrow_mut() = Some(work.await);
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
            assert_eq!(
                found.next().await.transpose().unwrap().as_deref(),
                Some("katten")
            );
            drop(search);
            drop(found);

            let (sender, mut results) = record::latest(&sensor);

            sender.send(7);
            sender.send(8);
            drop(sender);
            assert_eq!(results.next().await.er(())?.er(())?.er(())?, 1);
            assert!(results.next().await.is_none());
            assert_eq!(record(&sensor, 9).await.er(())?.er(())?, 2);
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
            assert_eq!(record(&plain, 9).await.er(())?.er(())?, 1);
            assert_eq!(record(&sensor, 7).await.er(())?.er(())?, 1);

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
    static QUEUED: RefCell<Option<embassy::Handle<Sensor, (), (), ()>>> = const { RefCell::new(None) };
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
                        .unwrap()
                        .unwrap(),
                );
            });
        }
    }
}

#[test]
fn queue_callbacks() -> ErTest {
    let readings = Rc::new(RefCell::new(Vec::new()));
    let (handle, owner) =
        aktor::local::channel::<Sensor, (), aktor::local::clock::Embassy>(2).unwrap();

    QUEUED.with(|stored| *stored.borrow_mut() = Some(handle.clone()));

    let waker = Waker::from(std::sync::Arc::new(QueueWake(AtomicBool::new(false))));
    let mut owner = Box::pin(owner.run(
        Sensor {
            readings: readings.clone(),
        },
        async |_| Ok(()),
    ));

    assert!(
        owner
            .as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );

    let mut first = record(&handle, 1)
        .send()
        .now_or_never()
        .er_test()?
        .er_test()?;

    handle.shutdown();

    let mut finished = false;

    for _ in 0..8 {
        if let Poll::Ready(result) = owner.as_mut().poll(&mut Context::from_waker(Waker::noop())) {
            result.er_test()?;
            finished = true;
            break;
        }
    }

    assert!(finished, "queued calls did not finish");
    assert_eq!(*readings.borrow(), [1, 2]);
    assert_eq!(first.try_take().er_test()?.er_test()?.er_test()?, 1);
    QUEUED.with(|stored| drop(stored.borrow_mut().take()));

    Ok(())
}

#[test]
#[allow(unsafe_code)]
fn reply_callbacks() -> ErTest {
    use core::task::{RawWaker, RawWakerVTable};

    type Run = LocalFuture<'static, Result<(), (embassy::OwnerError, String)>>;
    std::thread_local! {
        static OWNER: RefCell<Option<Run>> = const { RefCell::new(None) };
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
    let (handle, owner) =
        aktor::local::channel::<Sensor, (), aktor::local::clock::Embassy>(2).unwrap();
    let mut reply = record(&handle, 1)
        .send()
        .now_or_never()
        .er_test()?
        .er_test()?;

    OWNER.with(|stored| {
        *stored.borrow_mut() = Some(Box::pin(owner.run(Sensor { readings }, async |_| Ok(()))));
    });

    // The null data pointer owns nothing. Cloning polls only this thread's owner.
    let waker = unsafe { Waker::from_raw(RawWaker::new(core::ptr::null(), &CALLBACKS)) };
    let result = Pin::new(&mut reply).poll(&mut Context::from_waker(&waker));

    OWNER.with(|stored| drop(stored.borrow_mut().take()));

    let Poll::Ready(result) = result else {
        panic!("completion during waker clone was lost")
    };

    assert_eq!(result.er_test()?.er_test()?, 1);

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
    let (handle, owner) =
        aktor::local::channel::<Sensor, (), aktor::local::clock::Embassy>(2).unwrap();
    let (sender, mut results) = record::latest(&handle);

    LATEST.with(|stored| *stored.borrow_mut() = Some(sender.clone()));

    let wake = std::sync::Arc::new(LatestWake(AtomicBool::new(false)));
    let waker = Waker::from(wake.clone());
    let mut owner = Box::pin(owner.run(
        Sensor {
            readings: readings.clone(),
        },
        async |_| Ok(()),
    ));

    assert!(
        owner
            .as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );

    sender.send(1);
    assert!(wake.0.load(Ordering::SeqCst));
    assert!(
        owner
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    assert_eq!(results.next().await.er(())?.er(())?.er(())?, 1);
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
    drop(handle);
    owner.await.unwrap();

    Ok(())
}

use support::CountWake;

std::thread_local! {
    static CANCEL_OWNER: RefCell<Option<embassy::Owner<u32, ()>>> = const { RefCell::new(None) };
}

struct CancelWake;
#[allow(clippy::manual_noop_waker, reason = "its destructor cancels the owner")]
impl std::task::Wake for CancelWake {
    fn wake(self: std::sync::Arc<Self>) {}
}
impl Drop for CancelWake {
    fn drop(&mut self) {
        let owner = CANCEL_OWNER.with(|owner| owner.borrow_mut().take());
        drop(owner);
    }
}

#[test]
fn completion_callbacks() -> ErTest {
    for ready in [false, true] {
        let (handle, owner) =
            aktor::local::channel::<u32, (), aktor::local::clock::Embassy>(1).unwrap();

        let opening = owner.startup();
        CANCEL_OWNER.with(|stored| *stored.borrow_mut() = Some(owner));

        let completion = handle.completion();
        let mut waiting: LocalFuture<'_, Result<(), (embassy::OwnerError, String)>> = if ready {
            Box::pin(opening)
        } else {
            Box::pin(async {
                (&completion)
                    .await
                    .map_err(|(e, report)| (e.without_data(), report))
            })
        };

        let waker = Waker::from(std::sync::Arc::new(CancelWake));

        assert!(
            waiting
                .as_mut()
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        drop(waker);

        let Poll::Ready(Err(error)) = waiting
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
        else {
            panic!("owner cancellation did not reach its observer")
        };

        assert!(matches!(error.0, embassy::OwnerError::Cancelled));
    }

    struct Input;
    impl Drop for Input {
        fn drop(&mut self) {
            panic!("queued input drop failed");
        }
    }

    let (handle, owner) =
        aktor::local::channel::<u32, (), aktor::local::clock::Embassy>(1).unwrap();
    let reply = embassy::Request::new(
        &handle,
        aktor::operation::Operation {
            name: "discarded input",
            caller: core::panic::Location::caller(),
        },
        async |_: &mut u32, input: Input| drop(input),
        Input,
    )
    .send()
    .now_or_never()
    .er_test()?
    .er_test()?;

    drop(reply);

    let completion = handle.completion();
    let wake = std::sync::Arc::new(CountWake::default());
    let waker = Waker::from(wake.clone());
    let mut waiting = Box::pin(async {
        (&completion)
            .await
            .map_err(|(e, report)| (e.without_data(), report))
    });

    assert!(
        waiting
            .as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(owner))).is_err());
    assert!(wake.0.load(core::sync::atomic::Ordering::Relaxed) > 0);
    er_assert_err!(
        waiting.now_or_never().er_test()?,
        embassy::OwnerError::Cancelled
    );

    Ok(())
}

#[test]
fn latest_cancellation_wakes() -> ErTest {
    for running in [false, true] {
        let (handle, owner) =
            aktor::local::channel::<Sensor, (), aktor::local::clock::Embassy>(2).unwrap();
        let started = Rc::new(Signal::new());
        let release = Rc::new(Signal::new());
        let (sender, mut results) = hold(&handle, started, release).latest();
        let mut owner = Box::pin(owner.run(
            Sensor {
                readings: Rc::new(RefCell::new(Vec::new())),
            },
            async |_| Ok(()),
        ));

        if running {
            assert!(
                owner
                    .as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()))
                    .is_pending()
            );
        }

        let wake = std::sync::Arc::new(CountWake(core::sync::atomic::AtomicUsize::new(0)));
        let waker = Waker::from(wake.clone());
        let mut next = Box::pin(results.next());

        assert!(
            next.as_mut()
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        handle.shutdown();
        assert!(
            next.as_mut()
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );

        let before = wake.0.load(Ordering::SeqCst);

        drop(owner);
        assert!(
            wake.0.load(Ordering::SeqCst) > before,
            "owner cancellation lost its wake"
        );
        assert!(matches!(
            next.as_mut().poll(&mut Context::from_waker(&waker)),
            Poll::Ready(Some(Err(_)))
        ));
        drop(next);
        assert!(matches!(
            support::poll(Box::pin(results.next())),
            Poll::Ready(None)
        ));
        drop(sender);
    }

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
                    .await
                    .unwrap();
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
                embassy::Request::new(&sibling, op, async |value, ()| *value, ())
                    .await
                    .unwrap()
            },
            (),
        )
        .send()
        .await
        .er_test()?;
        assert_eq!(reply.await, Ok(17));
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

    assert_eq!(record(&actors.0, 85).await.er(())?.er(())?, 1);
    assert!(matches!(
        record(&actors.0, 0).await.er(())?,
        Err((SensorError { value: 0 }, _))
    ));

    let (input, mut output) = record::latest(&actors.0);

    input.send(1);
    input.send(2);
    assert_eq!(output.next().await.er(())?.er(())?.er(())?, 2);
    assert_eq!(record_many(&actors.1, [1, 2]).await.er(())?.er(())?, 2);
    tick.wait().await;
    assert_eq!(events.get() % 2, 0);

    actors.close_now();
    let report = actors.wait_until_closed().await;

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

    assert_eq!(record(&actors, 85).await.er(())?.er(())?, 1);
    actors.close_now();
    assert!(!actors.wait_until_closed().await.failed());

    Ok(())
}

#[embassy_executor::task]
async fn sensor_owner(owner: embassy::Owner<Sensor, &'static str>) {
    owner
        .run_with(
            async || {
                Timer::after_millis(1).await;

                Ok(Sensor {
                    readings: Rc::new(RefCell::new(Vec::new())),
                })
            },
            async |sensor| {
                Timer::after_millis(1).await;
                drop(sensor);

                Ok(())
            },
        )
        .await
        .unwrap();
}
