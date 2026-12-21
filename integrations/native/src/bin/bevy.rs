#[path = "../../../cli.rs"]
mod cli;

use aktor::*;
use cli::Report;
use std::{
    cell::{Cell, RefCell},
    convert::Infallible,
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

struct App {
    counter: AktorLocal<Counter>,
    movable: AktorTask<Movable>,
}

async fn boot(
    app: &AktorMainStarting,
    pool: &bevy_tasks::TaskPool,
    ended: Rc<Cell<bool>>,
) -> Result<App, (Infallible, String)> {
    let counter = AktorNew {
        name: "Bevy counter".into(),
        kind: AktorKind::BevyLocal { executor: pool },
        start: AktorStart::Ready(async || Counter(Rc::new(Cell::new(0)))),
        end: async move |counter: Counter| {
            assert_eq!(counter.0.get(), 7);
            ended.set(true);
        },
    };
    let counter = app.start(counter, ()).await;

    let movable = AktorNew {
        name: "Bevy task alongside local".into(),
        kind: AktorKind::BevyTask {
            stuck: AktorStuck::Kill,
            executor: pool,
        },
        start: AktorStart::Ready(async || Movable(Cell::new(0))),
        end: (),
    };
    let movable = app.start(movable, ()).await;

    Ok(App { counter, movable })
}

fn check() -> Result<(), Report> {
    let pool = bevy_tasks::TaskPool::new();
    let local: Result<(), Report> = pool.with_local_executor(|executor| {
        aktor::executor::block_on(executor.run(async {
            let ended = Rc::new(Cell::new(false));
            let app = aktor_main(AktorMainSetup {
                start: async |app| boot(app, &pool, ended.clone()).await,
                on_close: |_| {},
                grace: aktor::AktorGrace {
                    duration: Duration::from_secs(5),
                    process: AktorProcess::KeepRunning,
                },
            })
            .await?;

            assert_eq!(add(&app.counter, 3).await.get(), 3);

            let (input, mut output) = add::latest(&app.counter);

            input.send(4);
            assert_eq!(increment(&app.movable, 5).await, 5);

            let report = app.close_now().await;

            assert!(!report.failed(), "{report}");
            assert!(ended.get());
            assert_eq!(output.next().await.unwrap().get(), 7);
            assert!(output.next().await.is_none());
            drop(input);

            let signal = Rc::new(Signal::default());
            let notify = signal.clone();
            let interval = AktorNew {
                name: "Bevy interval".into(),
                kind: AktorKind::BevyLocal { executor: &pool },
                start: AktorStart::Ready(async || Counter(Rc::new(Cell::new(0)))),
                end: (),
            }
            .hooks(AktorHooks {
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
            });
            let app = aktor_main(AktorMainSetup {
                start: async |app| app.start(interval, ()).await,
                on_close: |_| {},
                grace: aktor::AktorGrace {
                    duration: Duration::from_millis(200),
                    process: AktorProcess::KeepRunning,
                },
            })
            .await?;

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
            let report = app.close_now().await;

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
    gate: Option<tokio::sync::oneshot::Receiver<()>>,
    heartbeat: Option<tokio::sync::oneshot::Sender<()>>,
}

#[aktor]
async fn tick(state: &mut Busy) {
    if let Some(gate) = state.gate.take() {
        gate.await.unwrap();
    }

    state.count.fetch_add(1, Ordering::Relaxed);
    if let Some(heartbeat) = state.heartbeat.take() {
        heartbeat.send(()).unwrap();
    }
}

fn cooperative() -> Result<(), Report> {
    let pool = bevy_tasks::TaskPoolBuilder::new().num_threads(1).build();
    let count = Arc::new(AtomicUsize::new(0));
    let observed = count.clone();
    let (heartbeat, waiting) = tokio::sync::oneshot::channel();
    let (release, gate) = tokio::sync::oneshot::channel();
    let sibling = pool.spawn(async move {
        waiting.await.unwrap();
        observed.load(Ordering::Relaxed)
    });

    aktor::executor::block_on(async {
        let busy = AktorNew {
            name: "Bevy busy owner".into(),
            kind: AktorKind::BevyTask {
                stuck: AktorStuck::Kill,
                executor: &pool,
            },
            start: AktorStart::Ready(async move || Busy {
                count,
                gate: Some(gate),
                heartbeat: Some(heartbeat),
            }),
            end: (),
        }
        .capacity(256);
        let app = aktor_main(AktorMainSetup {
            start: async |app| app.start(busy, ()).await,
            on_close: |_| {},
            grace: aktor::AktorGrace {
                duration: Duration::from_secs(5),
                process: AktorProcess::KeepRunning,
            },
        })
        .await?;

        for _ in 0..256 {
            drop(tick(&app).push());
        }
        release.send(()).unwrap();

        let progress = sibling.await;
        let report = app.close_now().await;

        assert!(!report.failed(), "{report}");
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
    let counter = AktorNew {
        name: "Bevy movable counter".into(),
        kind: AktorKind::BevyTask {
            stuck: AktorStuck::Kill,
            executor: pool,
        },
        start: AktorStart::Ready(async || Movable(Cell::new(0))),
        end: async move |counter: Movable| {
            *end.lock().unwrap() = Some(counter.0.get());
        },
    };
    let app = aktor_main(AktorMainSetup {
        start: async |app| app.start(counter, ()).await,
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: Duration::from_millis(300),
            process: AktorProcess::KeepRunning,
        },
    })
    .await?;

    assert_eq!(increment(&app, 2).await, 2);

    let (notify, started) = std::sync::mpsc::channel();
    let (release, gate) = tokio::sync::oneshot::channel();
    let reply = delayed(&app, notify, gate).push();

    started.recv_timeout(Duration::from_secs(1)).unwrap();

    drop(reply);
    release.send(()).unwrap();

    let (input, mut output) = increment::latest(&app);

    input.send(4);

    let report = app.close_now().await;

    assert!(!report.failed(), "{report}");
    assert_eq!(*ended.lock().unwrap(), Some(7));
    assert_eq!(output.next().await, Some(7));
    assert!(output.next().await.is_none());
    drop(input);

    let (notify, started) = std::sync::mpsc::channel();
    let interval = AktorNew {
        name: "Bevy movable interval".into(),
        kind: AktorKind::BevyTask {
            stuck: AktorStuck::Kill,
            executor: pool,
        },
        start: AktorStart::Ready(async || Movable(Cell::new(0))),
        end: (),
    }
    .hooks(AktorHooks {
        intervals: vec![AktorInterval::new(
            Duration::from_millis(1),
            move |_counter: AktorTaskState<Movable>| {
                let _ = notify.send(());
                async move { core::future::pending::<()>().await }
            },
        )],
        before_each: (),
        after_each: (),
    });
    let app = aktor_main(AktorMainSetup {
        start: async |app| app.start(interval, ()).await,
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: Duration::from_millis(200),
            process: AktorProcess::KeepRunning,
        },
    })
    .await?;

    started.recv_timeout(Duration::from_secs(1)).unwrap();

    let start = std::time::Instant::now();
    let report = app.close_now().await;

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
