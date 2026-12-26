#[path = "../../../cli.rs"]
mod cli;

use aktor::*;
use cli::Report;
use std::{
    cell::Cell,
    process::ExitCode,
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
        mpsc,
    },
    time::Duration,
};
use tokio::sync::{Notify, oneshot};

struct Counter(Rc<Cell<u32>>);

#[aktor]
async fn add(counter: &mut Counter, by: u32) -> Rc<Cell<u32>> {
    counter.0.set(counter.0.get() + by);
    counter.0.clone()
}

struct App {
    counter: AktorLocal<Counter>,
    movable: AktorOnTask<Movable>,
}

static LOCAL_TURNS: AtomicUsize = AtomicUsize::new(0);
static TASK_TURNS: AtomicUsize = AtomicUsize::new(0);

fn turned(turns: &AtomicUsize) -> AktorNext {
    match turns.fetch_add(1, Ordering::SeqCst) {
        0 => AktorNext::At(AktorInstant::now() + Duration::from_millis(1)),
        1 => AktorNext::Now,
        _ => AktorNext::AfterCall,
    }
}

async fn boot(
    app: &AktorMainStarting,
    pool: &bevy_tasks::TaskPool,
    ended: Rc<Cell<bool>>,
) -> AktorDone<App> {
    let counter = AktorNew {
        name: "Bevy counter".into(),
        kind: AktorKind::BevyLocal {
            stuck: AktorStuck::Cancel,
            executor: pool,
        },
        start: AktorStart::Ready(async || Counter(Rc::new(Cell::new(0)))),
        end: async move |counter: Counter| {
            assert_eq!(counter.0.get(), 7);
            ended.set(true);
        },
    }
    .hooks(AktorHooks {
        turn: Some(|_| turned(&LOCAL_TURNS)),
        ..AktorHooks::NONE
    });
    let counter = app.start(counter, ()).await;

    let movable = AktorNew {
        name: "Bevy task alongside local".into(),
        kind: AktorKind::BevyTask {
            stuck: AktorStuck::Cancel,
            executor: pool,
        },
        start: AktorStart::Ready(async || Movable(Cell::new(0))),
        end: (),
    }
    .hooks(AktorHooks {
        turn: Some(|_| turned(&TASK_TURNS)),
        ..AktorHooks::NONE
    });
    let movable = app.start(movable, ()).await;

    AktorDone(App { counter, movable })
}

fn check() -> Result<(), Report> {
    let pool = bevy_tasks::TaskPool::new();
    let local: Result<(), Report> = pool.with_local_executor(|executor| {
        aktor_block_on(executor.run(async {
            let ended = Rc::new(Cell::new(false));
            let app = aktor_main(AktorMainSetup {
                start: async |app| boot(app, &pool, ended.clone()).await,
                on_failure: Box::new(|(_, report)| eprintln!("{report}")),
                on_close: Box::new(|_| {}),
                grace: Duration::from_secs(5),
                process: AktorProcess::KeepRunning,
            })
            .await?;

            let mut bell = AktorBell::new();
            while LOCAL_TURNS.load(Ordering::SeqCst) < 3 || TASK_TURNS.load(Ordering::SeqCst) < 3 {
                let rang = bell.next_for(Duration::from_millis(1)).await;
                assert_eq!(rang, AktorRang::TimedOut);
            }

            assert_eq!(add(&app.counter, 3).await.get(), 3);

            let (input, mut output) = add::latest(&app.counter);

            input.send(4);
            assert_eq!(increment(&app.movable, 5).await, 5);

            app.close_now().await?;

            assert!(ended.get());
            assert_eq!(output.next().await.unwrap().get(), 7);
            assert!(output.next().await.is_none());
            drop(input);

            let signal = Rc::new(Notify::new());
            let notify = signal.clone();
            let interval = AktorNew {
                name: "Bevy interval".into(),
                kind: AktorKind::BevyLocal {
                    stuck: AktorStuck::Cancel,
                    executor: &pool,
                },
                start: AktorStart::Ready(async || Counter(Rc::new(Cell::new(0)))),
                end: (),
            }
            .hooks(AktorHooks {
                intervals: vec![AktorInterval::new(
                    Duration::from_millis(1),
                    async move |_: &mut Counter| {
                        notify.notify_one();
                        core::future::pending::<()>().await;
                    },
                )],
                ..AktorHooks::NONE
            });
            let app = aktor_main(AktorMainSetup {
                start: async |app| app.start(interval, ()).await,
                on_failure: Box::new(|(_, report)| eprintln!("{report}")),
                on_close: Box::new(|_| {}),
                grace: Duration::from_millis(200),
                process: AktorProcess::KeepRunning,
            })
            .await?;

            signal.notified().await;

            let start = std::time::Instant::now();
            let closed = app.close_now().await;

            assert!(start.elapsed() >= Duration::from_millis(190), "{closed:?}");
            Ok(())
        }))
    });

    local?;
    aktor_block_on(task(&pool))?;
    cooperative()
}

struct Busy {
    count: Arc<AtomicUsize>,
    gate: Option<oneshot::Receiver<()>>,
    heartbeat: Option<oneshot::Sender<()>>,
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
    let (heartbeat, waiting) = oneshot::channel();
    let (release, gate) = oneshot::channel();
    let sibling = pool.spawn(async move {
        waiting.await.unwrap();
        observed.load(Ordering::Relaxed)
    });

    aktor_block_on(async {
        let busy = AktorNew {
            name: "Bevy busy owner".into(),
            kind: AktorKind::BevyTask {
                stuck: AktorStuck::Cancel,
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
            on_failure: Box::new(|(_, report)| eprintln!("{report}")),
            on_close: Box::new(|_| {}),
            grace: Duration::from_secs(5),
            process: AktorProcess::KeepRunning,
        })
        .await?;

        for _ in 0..256 {
            drop(tick(&app).push());
        }
        release.send(()).unwrap();

        let progress = sibling.await;
        app.close_now().await?;

        assert!(
            progress > 0 && progress < 256,
            "heartbeat saw {progress} jobs"
        );
        Ok(())
    })
}

struct Movable(Cell<u32>);

#[aktor]
async fn increment(counter: &mut Movable, by: u32) -> u32 {
    counter.0.set(counter.0.get() + by);
    counter.0.get()
}

#[aktor]
async fn delayed(
    counter: &mut Movable,
    started: mpsc::Sender<()>,
    gate: oneshot::Receiver<()>,
) -> Result<u32, Box<dyn std::error::Error + Send + Sync>> {
    started.send(())?;
    gate.await?;

    counter.0.set(counter.0.get() + 1);
    Ok(counter.0.get())
}

async fn task(pool: &bevy_tasks::TaskPool) -> Result<(), Report> {
    let (end, mut ended) = oneshot::channel();
    let counter = AktorNew {
        name: "Bevy movable counter".into(),
        kind: AktorKind::BevyTask {
            stuck: AktorStuck::Cancel,
            executor: pool,
        },
        start: AktorStart::Ready(async || Movable(Cell::new(0))),
        end: async move |counter: Movable| {
            end.send(counter.0.get()).unwrap();
        },
    };
    let app = aktor_main(AktorMainSetup {
        start: async |app| app.start(counter, ()).await,
        on_failure: Box::new(|(_, report)| eprintln!("{report}")),
        on_close: Box::new(|_| {}),
        grace: Duration::from_millis(300),
        process: AktorProcess::KeepRunning,
    })
    .await?;

    assert_eq!(increment(&app, 2).await, 2);

    let (notify, started) = mpsc::channel();
    let (release, gate) = oneshot::channel();
    let reply = delayed(&app, notify, gate).push();

    started.recv_timeout(Duration::from_secs(1)).unwrap();

    drop(reply);
    release.send(()).unwrap();

    let (input, mut output) = increment::latest(&app);

    input.send(4);

    app.close_now().await?;

    assert_eq!(ended.try_recv(), Ok(7));
    assert_eq!(output.next().await, Some(7));
    assert!(output.next().await.is_none());
    drop(input);

    let (notify, started) = mpsc::channel();
    let interval = AktorNew {
        name: "Bevy movable interval".into(),
        kind: AktorKind::BevyTask {
            stuck: AktorStuck::Cancel,
            executor: pool,
        },
        start: AktorStart::Ready(async || Movable(Cell::new(0))),
        end: (),
    }
    .hooks(AktorHooks {
        intervals: vec![AktorInterval::new(
            Duration::from_millis(1),
            move |_counter: AktorOnTaskState<Movable>| {
                let _ = notify.send(());
                async move { core::future::pending::<()>().await }
            },
        )],
        ..AktorHooks::NONE
    });
    let app = aktor_main(AktorMainSetup {
        start: async |app| app.start(interval, ()).await,
        on_failure: Box::new(|(_, report)| eprintln!("{report}")),
        on_close: Box::new(|_| {}),
        grace: Duration::from_millis(200),
        process: AktorProcess::KeepRunning,
    })
    .await?;

    started.recv_timeout(Duration::from_secs(1)).unwrap();

    let start = std::time::Instant::now();
    let closed = app.close_now().await;

    assert!(start.elapsed() >= Duration::from_millis(190), "{closed:?}");
    Ok(())
}

fn main() -> ExitCode {
    cli::exit(check())
}
