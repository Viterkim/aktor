mod bench;
mod counter;

use actify::Handle;
use aktor::*;
use aktor_extras::one_core;
use bench::*;
use counter::*;
use er::*;
use kameo::actor::Spawn;
use std::{hint::black_box, thread, time::Duration};
use tokio::{
    runtime::{Builder, Runtime},
    sync::mpsc,
    task::{JoinHandle, LocalSet, spawn_local},
};

const CAPACITY: usize = 100;

struct Bench {
    runtime: Runtime,
    local: LocalSet,
    allocations: Counts,
}
impl Bench {
    fn task(&self) -> AktorKind::TokioTask {
        AktorKind::TokioTask {
            runtime: self.runtime.handle().clone(),
        }
    }
}

struct Counters {
    local: AktorLocal<Counter>,
    task: AktorOnTask<Counter>,
    tokio: Aktor<Counter>,
    standard: Aktor<Counter>,
}

macro_rules! counter {
    ($name:literal, $kind:expr) => {
        AktorNew {
            name: $name.into(),
            kind: $kind,
            start: AktorStart::Ready(async || Counter(0)),
            end: (),
        }
        .capacity(CAPACITY)
    };
}

#[cfg(feature = "count")]
mod memory;

#[derive(Er)]
struct BootErr;
async fn boot(app: &AktorApp, bench: &Bench) -> ErResult<Counters, BootErr> {
    let local = AktorKind::TokioLocal {
        executor: &bench.local,
    };
    let local = aktor_start(app, counter!("local", local)).await.er(())?;

    let task = counter!("task", bench.task());
    let task = aktor_start(app, task).await.er(())?;

    let tokio = aktor_start(app, counter!("tokio", AktorKind::TokioThread))
        .await
        .er(())?;

    let standard = aktor_start(app, counter!("standard", AktorKind::StdThread))
        .await
        .er(())?;

    Ok(Counters {
        local,
        task,
        tokio,
        standard,
    })
}

fn direct(runtime: &Runtime) -> [Case<'_>; 2] {
    [
        Case::new("Handwritten function", |calls| {
            let mut state = Counter(0);

            for _ in 0..calls {
                let result = state.add(black_box(1));
                black_box(&result);
            }

            Ok(())
        }),
        Case::new("step", move |calls| {
            runtime.block_on(async {
                let mut state = Counter(0);

                for _ in 0..calls {
                    let result = step(&mut state, black_box(1)).await;
                    black_box(&result);
                }
            });

            Ok(())
        }),
    ]
}

fn caller<'a>(
    bench: &'a Bench,
    name: &'static str,
    spawn: impl Fn(u32) -> JoinHandle<ErResult<(), CallErr>> + 'a,
) -> Case<'a> {
    Case::new(name, move |n| {
        bench
            .local
            .block_on(&bench.runtime, async { spawn(n).await.er(())? })
    })
}

async fn calls<H>(
    n: u32,
    handle: H,
    call: impl AsyncFn(&H) -> ErResult<u64, CallErr>,
) -> ErResult<(), CallErr> {
    for _ in 0..n {
        let result = call(&handle).await?;
        black_box(&result);
    }

    Ok(())
}

fn tasks(
    bench: &Bench,
    actors: &Counters,
    runner: &AktorInRunner<AktorOnTask<Counter>>,
) -> ErResult<(), TableErr> {
    let (local_tx, receiver) = mpsc::channel(CAPACITY);
    bench.local.spawn_local(serve(receiver));

    let (task_tx, receiver) = mpsc::channel(CAPACITY);
    bench.runtime.spawn(serve(receiver));

    let actify = Handle::new(Counter(0));
    let kameo = Counter::spawn(Counter(0));
    bench.runtime.block_on(kameo.wait_for_startup());

    let cases = [
        caller(bench, "Handwritten local task", |n| {
            spawn_local(calls(n, local_tx.clone(), ask))
        }),
        caller(bench, "Handwritten task", |n| {
            tokio::spawn(calls(n, task_tx.clone(), ask))
        }),
        caller(bench, "Aktor TokioLocal", |n| {
            spawn_local(calls(n, actors.local.clone(), async |h| {
                Ok(step(h, 1).await)
            }))
        }),
        caller(bench, "Aktor TokioTask", |n| {
            tokio::spawn(calls(
                n,
                actors.task.clone(),
                async |h| Ok(step(h, 1).await),
            ))
        }),
        caller(bench, "Aktor TokioTask runner", |n| {
            tokio::spawn(calls(n, runner.clone(), async |h| step(h, 1).await.er(())))
        }),
        caller(bench, "Actify", |n| {
            tokio::spawn(calls(n, actify.clone(), async |h| Ok(h.add(1).await)))
        }),
        caller(bench, "Kameo", |n| {
            tokio::spawn(calls(n, kameo.clone(), async |h| {
                h.ask(Add(1)).await.er(())
            }))
        }),
    ];

    compare("Native tasks", &cases, &bench.allocations, 1024)
}

#[derive(Er)]
struct ThreadsErr;
fn threads(bench: &Bench, actors: &Counters) -> ErResult<(), ThreadsErr> {
    let driver = Builder::new_current_thread().enable_all().build().er(())?;

    thread::scope(|scope| {
        let (thread_tx, receiver) = mpsc::channel(CAPACITY);
        scope.spawn(move || driver.block_on(serve(receiver)));

        let cases = [
            caller(bench, "Handwritten thread", |n| {
                tokio::spawn(calls(n, thread_tx.clone(), ask))
            }),
            caller(bench, "Aktor TokioThread", |n| {
                tokio::spawn(calls(n, actors.tokio.clone(), async |h| {
                    Ok(step(h, 1).await)
                }))
            }),
            caller(bench, "Aktor StdThread", |n| {
                tokio::spawn(calls(n, actors.standard.clone(), async |h| {
                    Ok(step(h, 1).await)
                }))
            }),
        ];

        table("Dedicated threads", &cases, None).er(())
    })
}

#[derive(Er)]
struct RunErr;
fn run(bench: &Bench, app: &AktorApp, actors: &Counters) -> ErResult<(), RunErr> {
    let runner = aktor_runner(AktorRunnerSetup::InApp {
        app,
        on_close: AktorOnClose::Return,
    });
    let starting = aktor_start(runner, counter!("runner", bench.task()));
    let runner = bench.runtime.block_on(starting).er(())?;
    let measured = tasks(bench, actors, &runner);
    let closed = bench.runtime.block_on(runner.close_now());
    er_all!((), [measured, closed])?;

    if !cfg!(feature = "count") {
        threads(bench, actors).er(())?;
    }

    Ok(())
}

fn main() -> ErMain {
    let allocations = counts().er(())?;
    one_core().er(())?;

    let bench = Bench {
        runtime: Builder::new_current_thread().enable_all().build().er(())?,
        local: LocalSet::new(),
        allocations,
    };
    let _entered = bench.runtime.enter();

    #[cfg(feature = "count")]
    if std::env::args().nth(1).as_deref() == Some("memory") {
        return memory::run(&bench);
    }

    compare(
        "Direct state",
        &direct(&bench.runtime),
        &bench.allocations,
        1024,
    )
    .er(())?;

    let app = aktor_app(AktorAppSetup {
        on_failure: Box::new(|(_, report)| eprintln!("{report}")),
        on_close: Box::new(|_| {}),
        grace: AktorLimit::For(Duration::from_secs(5)),
        process: AktorProcess::KeepRunning,
    });
    let actors = bench
        .local
        .block_on(&bench.runtime, boot(&app, &bench))
        .er(())?;

    let result = run(&bench, &app, &actors);
    let closed = bench.local.block_on(&bench.runtime, app.close_now());
    er_all!((), [result, closed])?;

    Ok(())
}
