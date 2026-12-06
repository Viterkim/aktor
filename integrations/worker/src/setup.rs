use aktor::*;
use er::*;
use futures_util::FutureExt;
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

struct Counter {
    value: Rc<Cell<u32>>,
}

#[aktor(latest)]
async fn add(counter: &mut Counter, by: u32) -> Rc<Cell<u32>> {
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
    let cleaned = Rc::new(Cell::new(false));
    let end = cleaned.clone();
    let interval = Rc::new(Cell::new(false));
    let tick = interval.clone();
    let (closed, closing) = tokio::sync::oneshot::channel();
    let hook_cleaned = cleaned.clone();
    let actors = aktor_start(AktorSetup {
        actors: AktorNew {
            name: "browser counter".into(),
            kind: AktorKind::BrowserLocal,
            start: AktorStart::Ready(async move || Counter { value: count }),
            end: async move |_: Counter| {
                end.set(true);
            },
            hooks: AktorHooks {
                intervals: vec![AktorInterval::new(
                    Duration::from_millis(5),
                    async move |_: &mut Counter| {
                        tick.set(true);
                    },
                )],
                before_each: move |_: &mut Counter, _: operation::Operation| {
                    log.set(log.get() + 1);
                },
                after_each: (),
            },
            capacity: 32,
        },
        on_close: move |report| {
            assert!(hook_cleaned.get());
            closed.send(report).unwrap();
        },
        grace: Duration::from_secs(5),
    });
    let (actors, _) = actors.await.er("start browser counter")?;

    let local = Rc::new(Cell::new(false));
    let done = local.clone();
    (*actors)
        .spawn(
            async move {
                done.set(true);
            },
            AktorJob::FinishBeforeEnd,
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

    let timed = wait(&actors, 20).timeout(Duration::from_millis(1)).await;

    if !matches!(timed, Err(AktorTimeoutError { .. })) {
        er_bail!("browser timeout did not expire after admission");
    }

    if add(&actors, 0).await.get() != 8 || !interval.get() || before.get() < 4 {
        er_bail!("timed operation or owner hooks did not run");
    }

    let report = actors.close_now().await;
    let notified = closing.await.er("close notification")?;

    if report.to_string() != notified.to_string() || report.failed() || !cleaned.get() {
        er_bail!("browser local cleanup");
    }

    let actors = aktor_start(AktorSetup {
        actors: AktorNew {
            name: "supplied browser executor".into(),
            kind: AktorKind::Local::<local::clock::Browser, _, _>(|future| {
                wasm_bindgen_futures::spawn_local(future);
                Ok::<(), ((), String)>(())
            }),
            start: AktorStart::Ready(async || Counter {
                value: Rc::new(Cell::new(0)),
            }),
            end: (),
            hooks: AktorHooks::NONE,
            capacity: 32,
        },
        on_close: |_| {},
        grace: Duration::from_secs(5),
    });
    let (actors, _) = actors.await.er("start supplied executor")?;

    let timed = wait(&actors, 10).timeout(Duration::from_millis(1)).await;

    if !matches!(timed, Err(AktorTimeoutError { .. })) {
        er_bail!("supplied executor timeout");
    }

    if add(&actors, 0).await.get() != 1 {
        er_bail!("supplied executor lost admitted work");
    }

    let report = actors.close_now().await;

    if report.failed() {
        er_bail!("supplied executor cleanup");
    }

    let actors = aktor_start(AktorSetup {
        actors: AktorNew {
            name: "custom browser executor".into(),
            kind: AktorKind::Custom(
                local::clock::Browser,
                |future| {
                    wasm_bindgen_futures::spawn_local(future);
                    Ok::<(), ((), String)>(())
                },
                local::serve,
            ),
            start: AktorStart::Ready(async || Counter {
                value: Rc::new(Cell::new(0)),
            }),
            end: (),
            hooks: AktorHooks::NONE,
            capacity: 32,
        },
        on_close: |_| {},
        grace: Duration::from_secs(5),
    });
    let (actors, _) = actors.await.er("start custom executor")?;

    if add(&actors, 3).await.get() != 3 {
        er_bail!("custom browser call");
    }

    let report = actors.close_now().await;

    Ok(!report.failed())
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
    let (app, ()) = aktor_start(AktorSetup {
        actors: (),
        on_close: |_| {},
        grace: Duration::from_secs(5),
    })
    .await
    .er("start app")?;

    // The work runs until the runner closes, aktor_stopping() tells it. An Rc product, a page
    // runner's result never needs Send.
    let (capture, ()) = aktor_run(
        &app,
        AktorRunnerSetup {
            actors: AktorNew {
                name: "capture".into(),
                kind: AktorKind::BrowserLocal,
                start: AktorWork::run(
                    async move |_| {
                        aktor_stopping().stopped().await;
                        Ok::<_, ((), String)>(Rc::new(7_u32))
                    },
                    AktorJob::FinishBeforeEnd,
                ),
                end: (),
                hooks: AktorHooks::NONE,
                capacity: 1,
            },
            grace: Duration::from_secs(5),
            on_close: |_| {},
        },
    )
    .await
    .er("run capture")?;

    if echo(&capture, 7).await != Ok(7) {
        er_bail!("page runner call");
    }

    let ran = Rc::new(Cell::new(false));
    let job = ran.clone();
    let spawned = capture
        .spawn(async move { job.set(true) }, AktorJob::FinishBeforeEnd)
        .await;

    if spawned.is_err() || !ran.get() {
        er_bail!("page runner job");
    }

    let closing = capture.close_now();
    let late = capture.spawn(async {}, AktorJob::FinishBeforeEnd).await;

    if !matches!(late, Err((AktorJobError::Unfinished, _))) {
        er_bail!("page runner took a job while closing");
    }

    closing.await.into_result().er("page runner cleanup")?;

    let product = capture.result().await;

    if !matches!(&product, Ok(Ok(value)) if **value == 7) {
        er_bail!("page runner product");
    }

    if echo(&capture, 7).await != Err(AktorRunnerEnded) {
        er_bail!("page runner call after it ended");
    }

    // A failed work: the report has it, and result() has the typed error because the report does.
    let (failing, ()) = aktor_run(
        &app,
        AktorRunnerSetup {
            actors: AktorNew {
                name: "failing".into(),
                kind: AktorKind::BrowserLocal,
                start: AktorWork::run(
                    async move |_| Err::<u32, _>((7_u32, String::from("page work failed"))),
                    AktorJob::FinishBeforeEnd,
                ),
                end: (),
                hooks: AktorHooks::NONE,
                capacity: 1,
            },
            grace: Duration::from_secs(5),
            on_close: |_| {},
        },
    )
    .await
    .er("run failing")?;

    let report = failing.wait_until_closed().await.to_string();

    if !report.contains("page work failed") || failing.result().await != Ok(Err(7)) {
        er_bail!(PageRunnerErr::new("failed work report").er_save("report", report));
    }

    app.close_now().await;

    Ok(true)
}

#[aktor(latest)]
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
            let before = move |_: &mut Cell<u32>, _: operation::Operation| {
                counted.fetch_add(1, Ordering::Relaxed);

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
                ($kind:expr) => {{
                    let actors = aktor_start(AktorSetup {
                        actors: AktorNew {
                            name: "browser budget".into(),
                            kind: $kind,
                            start: AktorStart::Ready(async || (Cell::new(0))),
                            end,
                            hooks: AktorHooks {
                                intervals: vec![],
                                before_each: before,
                                after_each: (),
                            },
                            capacity: 4096,
                        },
                        on_close: |_| {},
                        grace: Duration::from_secs(5),
                    });
                    let (actors, _) = actors.await.er(run)?;

                    observe_budget(
                        &actors,
                        || actors.close_now(),
                        entered,
                        count,
                        cleaned,
                        stop,
                        |handle| increment(handle, 1).send().now_or_never().is_some(),
                    )
                    .await
                    .er(run)?
                }};
            }

            let observed = match mode {
                0 => check!(AktorKind::BrowserLocal),
                1 => check!(AktorKind::BevyLocal { executor: &pool }),
                2 => check!(AktorKind::BevyTask {
                    stuck: AktorStuck::Kill,
                    executor: &pool
                }),
                _ => check!(AktorKind::Local::<local::clock::Browser, _, _>(|future| {
                    wasm_bindgen_futures::spawn_local(future);
                    Ok::<(), ((), String)>(())
                })),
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
    AdmissionBlocked,
    NotStarted,
    Cleanup { cleanups: u32 },
}
async fn observe_budget<H, F: Future<Output = AktorShutdownReport>>(
    actors: &H,
    close: impl Fn() -> F,
    entered: tokio::sync::oneshot::Receiver<()>,
    count: Arc<AtomicU32>,
    cleaned: Arc<AtomicU32>,
    stop: bool,
    send: impl Fn(&H) -> bool,
) -> ErResult<u32, ObserveBudgetErr> {
    for _ in 0..4096 {
        if !send(actors) {
            let report = close().await.to_string();
            er_bail!(ObserveBudgetErr::AdmissionBlocked.er_save("report", report));
        }
    }

    entered.await.er(ObserveBudgetErr::not_started)?;
    gloo_timers::future::TimeoutFuture::new(0).await;
    let observed = count.load(Ordering::Relaxed);

    if !stop {
        while count.load(Ordering::Relaxed) < 4096 {
            gloo_timers::future::TimeoutFuture::new(0).await;
        }
    }

    let report = close().await;
    let cleanups = cleaned.load(Ordering::Relaxed);

    if report.failed() || cleanups != 1 {
        let error = ObserveBudgetErr::cleanup(cleanups);
        er_bail!(error.er_save("report", report.to_string()));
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
        kind: AktorKind::BevyLocal { executor: &pool },
        start: AktorStart::Ready(async || Counter {
            value: Rc::new(Cell::new(0)),
        }),
        end: (),
        hooks: AktorHooks::NONE,
        capacity: 32,
    };

    let task_setup = AktorNew {
        name: "Bevy browser task".into(),
        kind: AktorKind::BevyTask {
            stuck: AktorStuck::Kill,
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
        hooks: AktorHooks::NONE,
        capacity: 32,
    };

    let actors = aktor_start(AktorSetup {
        actors: (local_setup, task_setup),
        on_close: |_| {},
        grace: Duration::from_secs(5),
    });
    let (actors, _) = actors.await.er("start Bevy owners")?;

    if add(&actors.0, 2).await.get() != 2 || increment(&actors.1, 2).await != 2 {
        er_bail!("Bevy ordinary calls");
    }

    let (release, gate) = tokio::sync::oneshot::channel();
    let mut reply = gated(&actors.1, gate).send().await;
    let timed = reply.timeout(Duration::from_millis(1)).await;

    if !matches!(timed, Err(AktorTimeoutError { .. })) {
        er_bail!("Bevy browser timeout");
    }

    drop(reply);

    if release.send(()).is_err() {
        er_bail!("Bevy operation was cancelled");
    }

    let (input, mut output) = increment::latest(&actors.1);

    input.send(4);

    let report = actors.close_now().await;

    if report.failed() || output.next().await != Some(7) || output.next().await.is_some() {
        er_bail!("Bevy browser cleanup/latest");
    }

    Ok(true)
}
