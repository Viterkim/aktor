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

type Counters = (
    AktorLocal<Counter, (), local::clock::Tokio>,
    AktorTask<Counter>,
    Aktor<Counter>,
    Aktor<Counter>,
);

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

#[derive(Er)]
struct StartErr;
fn start(bench: &Bench) -> ErResult<AktorStarted<Counters>, StartErr> {
    let local = AktorKind::TokioLocal {
        executor: &bench.local,
    };
    let task = AktorKind::TokioTask {
        stuck: AktorStuck::Kill,
        runtime: bench.runtime.handle().clone(),
    };

    let starting = aktor_start(AktorSetup {
        actors: (
            counter!("local", local),
            counter!("task", task),
            counter!("tokio", AktorKind::TokioThread(AktorStuck::Kill)),
            counter!("standard", AktorKind::StdThread(AktorStuck::Kill)),
        ),
        on_close: |_| {},
        grace: AktorGrace {
            duration: Duration::from_secs(5),
            process: AktorProcess::KeepRunning,
        },
    });

    let (actors, _) = bench.local.block_on(&bench.runtime, starting).er(())?;
    Ok(actors)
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

fn tasks(bench: &Bench, actors: &Counters) -> ErResult<(), TableErr> {
    let (local, task, _, _) = actors;
    let (hand_local, receiver) = mpsc::channel(CAPACITY);
    bench.local.spawn_local(serve(receiver));
    let (hand, receiver) = mpsc::channel(CAPACITY);
    bench.runtime.spawn(serve(receiver));

    let actify = Handle::new(Counter(0));
    let kameo = Counter::spawn(Counter(0));
    bench.runtime.block_on(kameo.wait_for_startup());

    let cases = [
        caller(bench, "Handwritten local task", |n| {
            spawn_local(calls(n, hand_local.clone(), ask))
        }),
        caller(bench, "Handwritten task", |n| {
            tokio::spawn(calls(n, hand.clone(), ask))
        }),
        caller(bench, "Aktor TokioLocal", |n| {
            spawn_local(calls(n, local.clone(), async |h| Ok(step(h, 1).await)))
        }),
        caller(bench, "Aktor TokioTask", |n| {
            tokio::spawn(calls(n, task.clone(), async |h| Ok(step(h, 1).await)))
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

fn cast<'a>(runtime: &'a Runtime, task: &'a AktorTask<Counter>) -> Case<'a> {
    Case::new("Aktor TokioTask cast", move |calls| {
        runtime.block_on(async {
            for _ in 0..calls {
                increment(task).cast().await;
            }
        });

        Ok(())
    })
}

#[derive(Er)]
struct ThreadsErr;
fn threads(bench: &Bench, actors: &Counters) -> ErResult<(), ThreadsErr> {
    let (_, _, tokio, standard) = actors;
    let driver = Builder::new_current_thread().enable_all().build().er(())?;

    thread::scope(|scope| {
        let (hand, receiver) = mpsc::channel(CAPACITY);
        scope.spawn(move || driver.block_on(serve(receiver)));

        let cases = [
            caller(bench, "Handwritten thread", |n| {
                tokio::spawn(calls(n, hand.clone(), ask))
            }),
            caller(bench, "Aktor TokioThread", |n| {
                tokio::spawn(calls(n, tokio.clone(), async |h| Ok(step(h, 1).await)))
            }),
            caller(bench, "Aktor StdThread", |n| {
                tokio::spawn(calls(n, standard.clone(), async |h| Ok(step(h, 1).await)))
            }),
        ];

        table("Dedicated threads", &cases, None).er(())
    })
}

#[derive(Er)]
struct RunErr;
fn run(bench: &Bench, actors: &Counters) -> ErResult<(), RunErr> {
    tasks(bench, actors).er(())?;

    let cast = cast(&bench.runtime, &actors.1);
    compare("Cast, queue of 100", &[cast], &bench.allocations, 16).er(())?;

    if !cfg!(feature = "count") {
        threads(bench, actors).er(())?;
    }

    Ok(())
}

#[derive(Er)]
struct ShutdownErr;
fn shutdown(bench: &Bench, actors: AktorStarted<Counters>) -> ErResult<(), ShutdownErr> {
    bench
        .local
        .block_on(&bench.runtime, actors.close_now())
        .into_result()
        .er(())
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

    compare(
        "Direct state",
        &direct(&bench.runtime),
        &bench.allocations,
        1024,
    )
    .er(())?;

    let actors = start(&bench).er(())?;
    let result = run(&bench, &actors);
    let closed = shutdown(&bench, actors);
    er_try!((), [result, closed])?;

    Ok(())
}
