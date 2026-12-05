use aktor::*;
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
    browser_budget().await?;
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
    let (actors, _) = actors
        .await
        .map_err(|(_, report)| JsValue::from_str(&report))?;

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
        .map_err(|(_, report)| JsValue::from_str(&report))?;
    assert!(local.get());

    let result = add(&actors, 2).await.unwrap();

    if !Rc::ptr_eq(&result, &value) || result.get() != 2 {
        return Err(JsValue::from_str("local state or output changed"));
    }

    let (sender, mut results) = add::latest(&actors);

    sender.send(3);
    sender.send(5);

    let result = results
        .next()
        .await
        .ok_or_else(|| JsValue::from_str("latest ended early"))?
        .unwrap();

    if result.get() != 7 {
        return Err(JsValue::from_str("latest did not coalesce"));
    }

    let timed = wait(&actors, 20).timeout(Duration::from_millis(1)).await;

    if !matches!(timed, Err(AktorTimeoutError { .. })) {
        return Err(JsValue::from_str(
            "browser timeout did not expire after admission",
        ));
    }

    if add(&actors, 0).await.unwrap().get() != 8 || !interval.get() || before.get() < 4 {
        return Err(JsValue::from_str(
            "timed operation or owner hooks did not run",
        ));
    }

    actors.close_now();
    let report = actors.wait_until_closed().await;
    let notified = closing
        .await
        .map_err(|error| JsValue::from_str(&error.to_string()))?;

    if report.to_string() != notified.to_string() || report.failed() || !cleaned.get() {
        return Err(JsValue::from_str("browser local cleanup"));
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
    let (actors, _) = actors
        .await
        .map_err(|(_, report)| JsValue::from_str(&report))?;

    let timed = wait(&actors, 10).timeout(Duration::from_millis(1)).await;

    if !matches!(timed, Err(AktorTimeoutError { .. })) {
        return Err(JsValue::from_str("supplied executor timeout"));
    }

    if add(&actors, 0).await.unwrap().get() != 1 {
        return Err(JsValue::from_str("supplied executor lost admitted work"));
    }

    actors.close_now();
    let report = actors.wait_until_closed().await;

    if report.failed() {
        return Err(JsValue::from_str("supplied executor cleanup"));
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
                async |mut runner: AktorInbox<'_, Counter>| {
                    while let Some(call) = runner.next().await {
                        call.run().await;
                    }

                    Ok(())
                },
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
    let (actors, _) = actors
        .await
        .map_err(|(_, report)| JsValue::from_str(&report))?;

    if add(&actors, 3).await.unwrap().get() != 3 {
        return Err(JsValue::from_str("custom browser call"));
    }

    actors.close_now();
    let report = actors.wait_until_closed().await;

    Ok(!report.failed())
}

#[aktor]
async fn echo(_: &mut (), value: u32) -> u32 {
    value
}

#[wasm_bindgen]
pub async fn page_runner_check() -> Result<bool, JsValue> {
    let (app, ()) = aktor_start(AktorSetup {
        actors: (),
        on_close: |_| {},
        grace: Duration::from_secs(5),
    })
    .await
    .map_err(|(_, report)| JsValue::from_str(&report))?;

    let (release, released) = tokio::sync::oneshot::channel::<()>();
    let (capture, ()) = aktor_run(
        &app,
        AktorRunnerSetup {
            actors: AktorNew {
                name: "capture".into(),
                kind: AktorKind::BrowserLocal,
                start: AktorWork::run(
                    async move |_| {
                        released.await.unwrap();
                        Ok::<_, ((), String)>(JsValue::from_str("captured"))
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
    .map_err(|(_, report)| JsValue::from_str(&report))?;

    if echo(&capture, 7).await != Ok(7) {
        return Err(JsValue::from_str("page runner call"));
    }

    // An Rc proves the job never needed Send.
    let ran = Rc::new(Cell::new(false));
    let job = ran.clone();
    let spawned = capture
        .spawn(async move { job.set(true) }, AktorJob::FinishBeforeEnd)
        .await;

    if spawned.is_err() || !ran.get() {
        return Err(JsValue::from_str("page runner job"));
    }

    capture.close_now();
    let late = capture.spawn(async {}, AktorJob::FinishBeforeEnd).await;

    if !matches!(late, Err((AktorJobError::Dropped, _))) {
        return Err(JsValue::from_str("page runner took a job while closing"));
    }

    release.send(()).unwrap();
    let product = capture.result().await;

    if !matches!(&product, Ok(Ok(value)) if value.as_string().as_deref() == Some("captured")) {
        return Err(JsValue::from_str("page runner product"));
    }

    app.close_now();
    app.wait_until_closed().await;

    Ok(true)
}

#[aktor(latest)]
async fn increment(counter: &mut Cell<u32>, by: u32) -> u32 {
    counter.set(counter.get() + by);
    counter.get()
}

async fn browser_budget() -> Result<(), JsValue> {
    let pool = bevy_tasks::TaskPool::new();
    let mut failures = Vec::new();

    for (mode, name) in ["BrowserLocal", "BevyLocal", "BevyTask", "Local<Browser>"]
        .into_iter()
        .enumerate()
    {
        for stop in [false, true] {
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
                    let (actors, _) = actors
                        .await
                        .map_err(|(_, report)| JsValue::from_str(&report))?;

                    observe_budget(
                        &actors,
                        || {
                            actors.close_now();
                            actors.wait_until_closed()
                        },
                        entered,
                        count,
                        cleaned,
                        stop,
                        |handle| increment(handle, 1).send().now_or_never().is_some(),
                    )
                    .await?
                }};
            }

            let observed = match mode {
                0 => check!(AktorKind::BrowserLocal),
                1 => check!(AktorKind::BevyLocal(&pool)),
                2 => check!(AktorKind::BevyTask(&pool, AktorStuck::Kill)),
                _ => check!(AktorKind::Local::<local::clock::Browser, _, _>(|future| {
                    wasm_bindgen_futures::spawn_local(future);
                    Ok::<(), ((), String)>(())
                })),
            };

            if observed == 4096 {
                failures.push(format!(
                    "{name}, stop {stop}: timer waited for all {observed} calls"
                ));
            }
        }
    }

    if failures.is_empty() {
        Ok(())
    } else {
        Err(JsValue::from_str(&failures.join("\n")))
    }
}

async fn observe_budget<H, F: Future<Output = AktorShutdownReport>>(
    actors: &H,
    close: impl Fn() -> F,
    entered: tokio::sync::oneshot::Receiver<()>,
    count: Arc<AtomicU32>,
    cleaned: Arc<AtomicU32>,
    stop: bool,
    send: impl Fn(&H) -> bool,
) -> Result<u32, JsValue> {
    for _ in 0..4096 {
        if !send(actors) {
            let report = close().await;
            return Err(JsValue::from_str(&format!("busy admission: {report}")));
        }
    }

    entered
        .await
        .map_err(|_| JsValue::from_str("busy owner did not start"))?;
    gloo_timers::future::TimeoutFuture::new(0).await;
    let observed = count.load(Ordering::Relaxed);

    if !stop {
        while count.load(Ordering::Relaxed) < 4096 {
            gloo_timers::future::TimeoutFuture::new(0).await;
        }
    }

    let report = close().await;

    if report.failed() || cleaned.load(Ordering::Relaxed) != 1 {
        return Err(JsValue::from_str(&format!("busy cleanup: {report}")));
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
    let pool = bevy_tasks::TaskPool::new();
    let local_setup = AktorNew {
        name: "Bevy browser local".into(),
        kind: AktorKind::BevyLocal(&pool),
        start: AktorStart::Ready(async || Counter {
            value: Rc::new(Cell::new(0)),
        }),
        end: (),
        hooks: AktorHooks::NONE,
        capacity: 32,
    };

    let task_setup = AktorNew {
        name: "Bevy browser task".into(),
        kind: AktorKind::BevyTask(&pool, AktorStuck::Kill),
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
    let (actors, _) = actors
        .await
        .map_err(|(_, report)| JsValue::from_str(&report))?;

    if add(&actors.0, 2).await.unwrap().get() != 2 || increment(&actors.1, 2).await != 2 {
        return Err(JsValue::from_str("Bevy ordinary calls"));
    }

    let (release, gate) = tokio::sync::oneshot::channel();
    let mut reply = gated(&actors.1, gate).send().await;
    let timed = reply.timeout(Duration::from_millis(1)).await;

    if !matches!(timed, Err(AktorTimeoutError { .. })) {
        return Err(JsValue::from_str("Bevy browser timeout"));
    }

    drop(reply);
    release
        .send(())
        .map_err(|_| JsValue::from_str("Bevy operation was cancelled"))?;

    let (input, mut output) = increment::latest(&actors.1);

    input.send(4);

    actors.close_now();
    let report = actors.wait_until_closed().await;

    if report.failed() || output.next().await != Some(7) || output.next().await.is_some() {
        return Err(JsValue::from_str("Bevy browser cleanup/latest"));
    }

    Ok(true)
}
