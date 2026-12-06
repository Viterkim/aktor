#[path = "../../../cli.rs"]
mod cli;

use aktor::*;
use cli::Report;
use std::{
    cell::{Cell, RefCell},
    process::ExitCode,
    rc::Rc,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Poll, Waker},
    time::Duration,
};

struct Counter(Rc<Cell<u32>>);

#[derive(Default)]
struct Signal {
    ready: Cell<bool>,
    wake: RefCell<Option<Waker>>,
}

#[aktor(latest)]
async fn add(counter: &mut Counter, by: u32) -> Rc<Cell<u32>> {
    counter.0.set(counter.0.get() + by);
    counter.0.clone()
}

fn check() -> Result<(), Report> {
    let pool = bevy_tasks::TaskPool::new();
    let local: Result<(), Report> = pool.with_local_executor(|executor| {
        aktor::executor::block_on(executor.run(async {
            let ended = Rc::new(Cell::new(false));
            let end = ended.clone();
            let local_setup = AktorNew {
                name: "Bevy counter".into(),
                kind: AktorKind::BevyLocal { executor: &pool },
                start: AktorStart::Ready(async || Counter(Rc::new(Cell::new(0)))),
                end: async move |counter: Counter| {
                    assert_eq!(counter.0.get(), 7);
                    end.set(true);
                },
                hooks: AktorHooks::NONE,
                capacity: 32,
            };

            let task_setup = AktorNew {
                name: "Bevy task alongside local".into(),
                kind: AktorKind::BevyTask {
                    stuck: AktorStuck::Kill,
                    executor: &pool,
                },
                start: AktorStart::Ready(async || Movable(Cell::new(0))),
                end: (),
                hooks: AktorHooks::NONE,
                capacity: 32,
            };

            let actors = aktor_start(AktorSetup {
                actors: (local_setup, task_setup),
                on_close: |_| {},
                grace: aktor::AktorGrace {
                    duration: Duration::from_secs(5),
                    process: AktorProcess::KeepRunning,
                },
            });
            let (actors, _) = actors.await?;

            assert_eq!(add(&actors.0, 3).await.get(), 3);

            let (input, mut output) = add::latest(&actors.0);

            input.send(4);
            assert_eq!(increment(&actors.1, 5).await, 5);

            let report = actors.close_now().await;

            assert!(!report.failed(), "{report}");
            assert!(ended.get());
            assert_eq!(output.next().await.unwrap().get(), 7);
            assert!(output.next().await.is_none());
            drop(input);

            let signal = Rc::new(Signal::default());
            let notify = signal.clone();
            let actors = aktor_start(AktorSetup {
                actors: AktorNew {
                    name: "Bevy interval".into(),
                    kind: AktorKind::BevyLocal { executor: &pool },
                    start: AktorStart::Ready(async || Counter(Rc::new(Cell::new(0)))),
                    end: (),
                    hooks: AktorHooks {
                        intervals: vec![AktorInterval::new(
                            Duration::from_millis(1),
                            async move |_: &mut Counter| {
                                notify.ready.set(true);
                                if let Some(wake) = notify.wake.take() {
                                    wake.wake();
                                }
                                core::future::pending::<()>().await;
                            },
                        )],
                        before_each: (),
                        after_each: (),
                    },
                    capacity: 32,
                },
                on_close: |_| {},
                grace: aktor::AktorGrace {
                    duration: Duration::from_millis(200),
                    process: AktorProcess::KeepRunning,
                },
            });
            let (actors, _) = actors.await?;

            std::future::poll_fn(|cx| {
                if signal.ready.get() {
                    Poll::Ready(())
                } else {
                    signal.wake.replace(Some(cx.waker().clone()));
                    Poll::Pending
                }
            })
            .await;

            let start = std::time::Instant::now();
            let report = actors.close_now().await;

            assert!(start.elapsed() >= Duration::from_millis(190), "{report}");
            Ok(())
        }))
    });

    local?;
    aktor::executor::block_on(task(&pool))?;
    cooperative()
}

struct Busy {
    count: Arc<AtomicUsize>,
    heartbeat: Option<tokio::sync::oneshot::Sender<()>>,
    done: Option<tokio::sync::oneshot::Sender<()>>,
}

#[aktor]
async fn tick(_: &mut Busy) {}

fn cooperative() -> Result<(), Report> {
    let pool = bevy_tasks::TaskPoolBuilder::new().num_threads(1).build();
    let count = Arc::new(AtomicUsize::new(0));
    let observed = count.clone();
    let counted = count.clone();
    let (heartbeat, waiting) = tokio::sync::oneshot::channel();
    let (done, finished) = tokio::sync::oneshot::channel();
    let sibling = pool.spawn(async move {
        waiting.await.unwrap();
        observed.load(Ordering::Relaxed)
    });

    aktor::executor::block_on(async {
        let actors = aktor_start(AktorSetup {
            actors: AktorNew {
                name: "Bevy busy owner".into(),
                kind: AktorKind::BevyTask {
                    stuck: AktorStuck::Kill,
                    executor: &pool,
                },
                start: AktorStart::Ready(async move || Busy {
                    count: counted,
                    heartbeat: Some(heartbeat),
                    done: Some(done),
                }),
                end: (),
                hooks: AktorHooks {
                    intervals: vec![],
                    before_each: |state: &mut Busy, _: operation::Operation| {
                        let count = state.count.fetch_add(1, Ordering::Relaxed) + 1;

                        if count == 1 {
                            state.heartbeat.take().unwrap().send(()).unwrap();
                        }

                        if count == 256 {
                            state.done.take().unwrap().send(()).unwrap();
                        }
                    },
                    after_each: (),
                },
                capacity: 1,
            },
            on_close: |_| {},
            grace: aktor::AktorGrace {
                duration: Duration::from_secs(5),
                process: AktorProcess::KeepRunning,
            },
        });
        let (actors, _) = actors.await?;

        for _ in 0..256 {
            tick(&actors).cast().await;
        }
        finished.await.unwrap();
        let progress = sibling.await;
        let report = actors.close_now().await;

        assert!(!report.failed(), "{report}");
        assert_eq!(count.load(Ordering::Relaxed), 256);
        assert!(
            progress > 0 && progress < 256,
            "heartbeat saw {progress} jobs"
        );
        Ok(())
    })
}

struct Movable(Cell<u32>);

#[aktor(latest)]
async fn increment(counter: &mut Movable, by: u32) -> u32 {
    counter.0.set(counter.0.get() + by);
    counter.0.get()
}

#[aktor]
async fn delayed(
    counter: &mut Movable,
    started: std::sync::mpsc::Sender<()>,
    gate: tokio::sync::oneshot::Receiver<()>,
) -> Result<u32, Box<dyn std::error::Error + Send + Sync>> {
    started.send(())?;
    gate.await?;

    counter.0.set(counter.0.get() + 1);
    Ok(counter.0.get())
}

async fn task(pool: &bevy_tasks::TaskPool) -> Result<(), Report> {
    let ended = Arc::new(Mutex::new(None));
    let end = ended.clone();
    let actors = aktor_start(AktorSetup {
        actors: AktorNew {
            name: "Bevy movable counter".into(),
            kind: AktorKind::BevyTask {
                stuck: AktorStuck::Kill,
                executor: pool,
            },
            start: AktorStart::Ready(async || Movable(Cell::new(0))),
            end: async move |counter: Movable| {
                *end.lock().unwrap() = Some(counter.0.get());
            },
            hooks: AktorHooks::NONE,
            capacity: 32,
        },
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: Duration::from_millis(300),
            process: AktorProcess::KeepRunning,
        },
    });
    let (actors, _) = actors.await?;

    assert_eq!(increment(&actors, 2).await, 2);

    let (notify, started) = std::sync::mpsc::channel();
    let (release, gate) = tokio::sync::oneshot::channel();
    let mut reply = delayed(&actors, notify, gate).send().await;

    started.recv_timeout(Duration::from_secs(1)).unwrap();

    let error = reply.timeout(Duration::from_millis(1)).await.unwrap_err();

    assert_eq!(error.duration, Duration::from_millis(1));
    drop(reply);
    release.send(()).unwrap();

    let (input, mut output) = increment::latest(&actors);

    input.send(4);

    let report = actors.close_now().await;

    assert!(!report.failed(), "{report}");
    assert_eq!(*ended.lock().unwrap(), Some(7));
    assert_eq!(output.next().await, Some(7));
    assert!(output.next().await.is_none());
    drop(input);

    let (notify, started) = std::sync::mpsc::channel();
    let actors = aktor_start(AktorSetup {
        actors: AktorNew {
            name: "Bevy movable interval".into(),
            kind: AktorKind::BevyTask {
                stuck: AktorStuck::Kill,
                executor: pool,
            },
            start: AktorStart::Ready(async || Movable(Cell::new(0))),
            end: (),
            hooks: AktorHooks {
                intervals: vec![AktorInterval::new(
                    Duration::from_millis(1),
                    move |_counter: AktorTaskState<Movable>| {
                        // The test only waits for the first tick.
                        let _ = notify.send(());
                        async move { core::future::pending::<()>().await }
                    },
                )],
                before_each: (),
                after_each: (),
            },
            capacity: 32,
        },
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: Duration::from_millis(200),
            process: AktorProcess::KeepRunning,
        },
    });
    let (actors, _) = actors.await?;

    started.recv_timeout(Duration::from_secs(1)).unwrap();

    let start = std::time::Instant::now();
    let report = actors.close_now().await;

    assert!(start.elapsed() >= Duration::from_millis(190), "{report}");
    Ok(())
}

fn main() -> ExitCode {
    cli::exit(check())
}

#[cfg(test)]
mod tests {
    use er::*;

    #[test]
    fn counter() -> ErTest {
        super::check().map_err(|error| error.0).er_test()
    }
}
