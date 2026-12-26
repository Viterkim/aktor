use aktor::*;
use er::*;
use std::{
    cell::Cell,
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicU32, Ordering},
    },
    time::Duration,
};
use wasm_bindgen::prelude::*;
use wasm_bindgen_futures::spawn_local;

struct Counter {
    value: Rc<Cell<u32>>,
}

#[aktor]
fn add(counter: &mut Counter, by: u32) -> Rc<Cell<u32>> {
    counter.value.set(counter.value.get() + by);
    counter.value.clone()
}

#[aktor]
async fn wait(counter: &mut Counter, millis: u32) -> u32 {
    gloo_timers::future::TimeoutFuture::new(millis).await;
    counter.value.set(counter.value.get() + 1);
    counter.value.get()
}

#[wasm_bindgen]
pub async fn local_setup_check() -> Result<bool, JsValue> {
    Ok(local_setup().await.er_report()?)
}

#[derive(Er)]
pub struct LocalSetupErr {
    pub msg: &'static str,
}
async fn local_setup() -> ErResult<bool, LocalSetupErr> {
    browser_budget().await.er("browser budget")?;

    let value = Rc::new(Cell::new(0));
    let count = value.clone();
    let before = Rc::new(Cell::new(0));
    let log = before.clone();
    let in_order = Rc::new(Cell::new(false));
    let end = in_order.clone();
    let interval = Rc::new(tokio::sync::Notify::new());
    let tick = interval.clone();
    let runner_ended = Rc::new(Cell::new(false));
    let runner_done = runner_ended.clone();
    let (closed, closing) = tokio::sync::oneshot::channel();
    let counter = AktorNew {
        name: "browser counter".into(),
        kind: AktorKind::BrowserLocal {
            stuck: AktorStuck::Cancel,
        },
        start: AktorStart::Ready(async move || Counter { value: count }),
        end: async move |_: Counter| {
            end.set(runner_ended.get());
        },
    }
    .hooks(AktorHooks {
        intervals: vec![AktorInterval::new(
            Duration::from_millis(5),
            async move |_: &mut Counter| {
                tick.notify_one();
            },
        )],
        before_each: Some(Box::new(move |_: &mut Counter, _: AktorOperation| {
            log.set(log.get() + 1);
        })),
        ..AktorHooks::NONE
    });

    let actors = aktor_main(AktorMainSetup {
        start: async |app| app.start(counter, ()).await,
        on_failure: Box::new(|(_, report)| eprintln!("{report}")),
        on_close: Box::new(move |told| closed.send((told, in_order.get())).unwrap()),
        grace: Duration::from_secs(5),
        process: AktorProcess::KeepRunning,
    })
    .await
    .er("start browser counter")?;

    let local = Rc::new(Cell::new(false));
    let done = local.clone();
    (*actors)
        .spawn(
            async move {
                done.set(true);
            },
            AktorAtStop::MustFinish,
        )
        .await
        .er("spawn local job")?;
    assert!(local.get());

    let result = add(&actors, 2).await;

    if !Rc::ptr_eq(&result, &value) || result.get() != 2 {
        er_bail!("local state or output changed");
    }

    let (sender, mut results) = add::latest(&actors);

    sender.send(3);
    sender.send(5);

    let result = results.next().await.er("latest ended early")?;

    if result.get() != 7 {
        er_bail!("latest did not coalesce");
    }

    drop(wait(&actors, 20).push());

    interval.notified().await;
    if add(&actors, 0).await.get() != 8 || before.get() < 4 {
        er_bail!("pushed call or owner hooks did not run");
    }

    let live = AktorNew {
        name: "live page runner".into(),
        kind: AktorKind::BrowserLocal {
            stuck: AktorStuck::Cancel,
        },
        start: AktorStart::Ready(async || ()),
        end: async move |()| runner_done.set(true),
    };
    let runner = aktor_runner(
        &actors,
        AktorRunnerSetup {
            start: async |runner| runner.start(live, ()).await,
            grace: AktorGrace::Own(Duration::from_secs(5)),
            on_close: AktorOnClose::ToApp,
        },
    )
    .await
    .er("start live runner")?;

    let closed = actors.close_now().await;
    drop(runner);
    let (notified, ordered) = closing.await.er("close notification")?;

    closed.er("browser runner and main cleanup")?;
    notified.er("browser cleanup notification")?;

    if !ordered {
        er_bail!("browser cleanup order");
    }

    Ok(true)
}

#[aktor]
async fn echo(_: &mut (), value: u32) -> u32 {
    value
}

#[wasm_bindgen]
pub async fn page_runner_check() -> Result<bool, JsValue> {
    Ok(page_runner().await.er_report()?)
}

#[derive(Er)]
pub struct PageRunnerErr {
    pub msg: &'static str,
}
async fn page_runner() -> ErResult<bool, PageRunnerErr> {
    struct Capture {
        echo: AktorInRunner<AktorLocal<()>>,
        camera: AktorWorkHandle<AktorWent<u32>>,
    }

    let app = aktor_app(AktorAppSetup {
        on_failure: Box::new(|(_, report)| eprintln!("{report}")),
        on_close: Box::new(|_| {}),
        grace: Duration::from_secs(5),
        process: AktorProcess::KeepRunning,
    });

    let capture = aktor_runner(
        &app,
        AktorRunnerSetup {
            start: async |runner| {
                let echo = AktorNew {
                    name: "echo".into(),
                    kind: AktorKind::BrowserLocal {
                        stuck: AktorStuck::Cancel,
                    },
                    start: AktorStart::Ready(async || ()),
                    end: (),
                };
                let echo = runner.start(echo, ()).await;

                let camera = aktor_task_local(
                    &runner,
                    AktorTaskLocalSetup {
                        name: "camera".into(),
                        kind: AktorTaskLocalKind::Browser,
                        life: AktorLife::EndsOwner,
                        at_stop: AktorAtStop::MustFinish,
                    },
                    async move |stop| {
                        stop.stopped().await;
                        AktorDone(7_u32)
                    },
                    |went| went,
                );

                AktorDone(Capture { echo, camera })
            },
            grace: AktorGrace::Own(Duration::from_secs(5)),
            on_close: AktorOnClose::ToApp,
        },
    )
    .await
    .er("run capture")?;

    if echo(&capture.echo, 7).await.er("page runner call")? != 7 {
        er_bail!("page runner call");
    }

    let (input, mut results) = echo(&capture.echo, 7).latest();
    if results.next().await.er_flat().er("page runner latest")? != 7 {
        er_bail!("page runner latest");
    }

    let (last, mut drained) = echo(&capture.echo, 8).latest();
    drop(last);
    if drained.next().await.er_flat().er("page runner drain")? != 8 {
        er_bail!("page runner lost its last input");
    }

    let ran = Rc::new(Cell::new(false));
    let job = ran.clone();
    capture
        .echo
        .spawn(async move { job.set(true) }, AktorAtStop::MustFinish)
        .await
        .er("spawn page runner job")?;

    if !ran.get() {
        er_bail!("page runner job");
    }

    let closing = capture.close_now();
    let save = capture.echo.spawn(async {}, AktorAtStop::MustFinish);
    let refresh = capture.echo.spawn(async {}, AktorAtStop::CanBeCut).await;

    match refresh {
        Err((AktorJobError::Stopped, _)) => {}
        other => er_bail!("page runner took a job while closing", other),
    }
    save.await.er("page runner lost a save while closing")?;

    closing.await.er("page runner cleanup")?;

    if drained.next().await.is_some() {
        er_bail!("drained page session reported a runner failure");
    }

    if results.next().await != Some(Err(AktorRunnerEnded)) || results.next().await.is_some() {
        er_bail!("live page session missed the runner ending");
    }
    drop(input);

    match capture.camera.result().await {
        AktorWent::Done(7) => {}
        other => er_bail!("page runner product", format!("{other:?}")),
    }

    if echo(&capture.echo, 7).await != Err(AktorRunnerEnded) {
        er_bail!("page runner call after it ended");
    }

    let (late, mut refused) = echo::latest(&capture.echo);
    late.send(7);
    drop(late);
    if refused.next().await != Some(Err(AktorRunnerEnded)) {
        er_bail!("page runner lost a refused input");
    }

    let failing = aktor_runner(
        &app,
        AktorRunnerSetup {
            start: async |runner| {
                aktor_task_local(
                    &runner,
                    AktorTaskLocalSetup {
                        name: "failing".into(),
                        kind: AktorTaskLocalKind::Browser,
                        life: AktorLife::EndsOwner,
                        at_stop: AktorAtStop::MustFinish,
                    },
                    async move |_| Err::<u32, _>((7_u32, String::from("page work failed"))),
                    |went| went,
                )
            },
            grace: AktorGrace::Own(Duration::from_secs(5)),
            on_close: AktorOnClose::ToApp,
        },
    )
    .await
    .er("run failing")?;

    match failing.result().await {
        AktorWent::Failed(7, report) if report.contains("page work failed") => {}
        other => er_bail!("failed work report", format!("{other:?}")),
    }

    app.close_now().await.er("close app")?;

    Ok(true)
}

#[aktor]
async fn increment(counter: &mut Cell<u32>, by: u32) -> u32 {
    counter.set(counter.get() + by);
    counter.get()
}

#[derive(Er)]
pub enum BrowserBudgetErr {
    Run { kind: &'static str, stop: bool },
    TimerWaited { runs: Vec<(&'static str, bool)> },
}
async fn browser_budget() -> ErResult<(), BrowserBudgetErr> {
    let pool = bevy_tasks::TaskPool::new();
    let mut waited = Vec::new();

    for (mode, name) in ["BrowserLocal", "BevyLocal", "BevyTask", "Local<Browser>"]
        .into_iter()
        .enumerate()
    {
        for stop in [false, true] {
            let run = move || BrowserBudgetErr::run(name, stop);
            let count = Arc::new(AtomicU32::new(0));
            let counted = count.clone();
            let cleaned = Arc::new(AtomicU32::new(0));
            let cleanup = cleaned.clone();
            let (started, entered) = tokio::sync::oneshot::channel();
            let mut started = Some(started);
            let before = move |_: &mut Cell<u32>, _: AktorOperation| {
                counted.fetch_add(1, Ordering::Relaxed);

                // Without some work, all the calls can finish before any timer is due.
                for step in 0..10_000 {
                    std::hint::black_box(step);
                }

                if let Some(started) = started.take() {
                    started.send(()).unwrap();
                }
            };
            let end = async move |state: Cell<u32>| {
                cleanup.fetch_add(1, Ordering::Relaxed);

                if state.get() == 4096 {
                    Ok(())
                } else {
                    Err(((), String::from("busy owner lost admitted work")))
                }
            };

            macro_rules! check {
                ($setup:ident { kind: $kind:expr $(, $field:ident: $value:expr)* }) => {{
                    let busy = AktorNew {
                        name: "browser budget".into(),
                        kind: $kind,
                        start: AktorStart::Ready(async || Cell::new(0)),
                        end,
                    }
                    .capacity(4096)
                    .hooks(AktorHooks {
                        before_each: Some(Box::new(before)),
                        ..AktorHooks::NONE
                    });
                    let actors = aktor_main($setup {
                        $($field: $value,)*
                        start: async |app| app.start(busy, ()).await,
                        grace: Duration::from_secs(5),
                    })
                    .await
                    .er(run)?;

                    for _ in 0..4096 {
                        drop(increment(&actors, 1).push());
                    }

                    observe_budget(|| actors.close_now(), entered, count, cleaned, stop)
                        .await
                        .er(run)?
                }};
            }

            let observed = match mode {
                0 => check!(AktorMainSetup {
                    kind: AktorKind::BrowserLocal {
                        stuck: AktorStuck::Cancel
                    },
                    on_failure: Box::new(|(_, report)| eprintln!("{report}")),
                    on_close: Box::new(|_| {}),
                    process: AktorProcess::KeepRunning
                }),
                1 => check!(AktorMainSetup {
                    kind: AktorKind::BevyLocal {
                        stuck: AktorStuck::Cancel,
                        executor: &pool
                    },
                    on_failure: Box::new(|(_, report)| eprintln!("{report}")),
                    on_close: Box::new(|_| {}),
                    process: AktorProcess::KeepRunning
                }),
                2 => check!(AktorMainSetup {
                    kind: AktorKind::BevyTask {
                        stuck: AktorStuck::Cancel,
                        executor: &pool
                    },
                    on_failure: Box::new(|(_, report)| eprintln!("{report}")),
                    on_close: Box::new(|_| {}),
                    process: AktorProcess::KeepRunning
                }),
                _ => check!(AktorLocalMainSetup {
                    kind: AktorKind::Local {
                        stuck: AktorStuck::Cancel
                    },
                    failure_ids: core::num::NonZeroU128::MIN,
                    on_failure: |(_, report)| crate::panic::log_error(&report),
                    clock: local::clock::Browser,
                    spawn: spawn_local,
                    on_close: |_| {}
                }),
            };

            if observed == 4096 {
                waited.push((name, stop));
            }
        }
    }

    if waited.is_empty() {
        return Ok(());
    }

    er_bail!(BrowserBudgetErr::timer_waited(waited))
}

#[derive(Er)]
pub enum ObserveBudgetErr {
    NotStarted,
    Cleanup { cleanups: u32 },
}
async fn observe_budget<F: Future<Output = AktorClosed>>(
    close: impl Fn() -> F,
    entered: tokio::sync::oneshot::Receiver<()>,
    count: Arc<AtomicU32>,
    cleaned: Arc<AtomicU32>,
    stop: bool,
) -> ErResult<u32, ObserveBudgetErr> {
    entered.await.er(ObserveBudgetErr::not_started)?;
    gloo_timers::future::TimeoutFuture::new(0).await;
    let observed = count.load(Ordering::Relaxed);

    if !stop {
        while count.load(Ordering::Relaxed) < 4096 {
            gloo_timers::future::TimeoutFuture::new(0).await;
        }
    }

    let closed = close().await;
    let cleanups = cleaned.load(Ordering::Relaxed);

    if closed.is_err() || cleanups != 1 {
        let error = ObserveBudgetErr::cleanup(cleanups);
        er_bail!(error.er_save("report", format!("{closed:?}")));
    }

    Ok(observed)
}

#[aktor]
async fn gated(
    counter: &mut Cell<u32>,
    gate: tokio::sync::oneshot::Receiver<()>,
) -> Result<u32, tokio::sync::oneshot::error::RecvError> {
    gate.await?;
    counter.set(counter.get() + 1);
    Ok(counter.get())
}

#[wasm_bindgen]
pub async fn bevy_setup_check() -> Result<bool, JsValue> {
    Ok(bevy_setup().await.er_report()?)
}

#[derive(Er)]
pub struct BevySetupErr {
    pub msg: &'static str,
}
async fn bevy_setup() -> ErResult<bool, BevySetupErr> {
    let pool = bevy_tasks::TaskPool::new();
    let local_setup = AktorNew {
        name: "Bevy browser local".into(),
        kind: AktorKind::BevyLocal {
            stuck: AktorStuck::Cancel,
            executor: &pool,
        },
        start: AktorStart::Ready(async || Counter {
            value: Rc::new(Cell::new(0)),
        }),
        end: (),
    };

    let task_setup = AktorNew {
        name: "Bevy browser task".into(),
        kind: AktorKind::BevyTask {
            stuck: AktorStuck::Cancel,
            executor: &pool,
        },
        start: AktorStart::Ready(async || Cell::new(0)),
        end: async |counter: Cell<u32>| {
            if counter.get() == 7 {
                Ok(())
            } else {
                Err(((), String::from("Bevy task lost admitted work")))
            }
        },
    };

    let actors = aktor_main(AktorMainSetup {
        start: async |app| {
            let counter = app.start(local_setup, ()).await;
            let task = app.start(task_setup, ()).await;

            (counter, task)
        },
        on_failure: Box::new(|(_, report)| eprintln!("{report}")),
        on_close: Box::new(|_| {}),
        grace: Duration::from_secs(5),
        process: AktorProcess::KeepRunning,
    })
    .await
    .er("start Bevy owners")?;
    let (counter, task) = &*actors;

    if add(counter, 2).await.get() != 2 || increment(task, 2).await != 2 {
        er_bail!("Bevy ordinary calls");
    }

    let (release, gate) = tokio::sync::oneshot::channel();
    let reply = gated(task, gate).push();

    if release.send(()).is_err() {
        er_bail!("Bevy operation was cancelled");
    }

    reply.await.er("Bevy task gate")?;

    let (input, mut output) = increment::latest(task);

    input.send(4);

    actors.close_now().await.er("Bevy browser cleanup")?;

    if output.next().await != Some(7) || output.next().await.is_some() {
        er_bail!("Bevy browser latest");
    }

    Ok(true)
}
