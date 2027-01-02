use aktor::*;
use er::*;
use gloo_timers::future::TimeoutFuture;
use std::{
    cell::Cell,
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicU32, Ordering},
    },
    time::Duration,
};
use tokio::sync::{Notify, oneshot};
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
    TimeoutFuture::new(millis).await;
    counter.value.set(counter.value.get() + 1);
    counter.value.get()
}

#[wasm_bindgen]
pub async fn local_setup_check() -> Result<bool, JsValue> {
    crate::squares::start(crate::page_app(Duration::from_secs(5)))
        .await
        .er_report()?;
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
    let calls = Rc::new(Cell::new(0));
    let before_each = calls.clone();
    let in_order = Rc::new(Cell::new(false));
    let end = in_order.clone();
    let interval = Rc::new(Notify::new());
    let tick = interval.clone();
    let runner_ended = Rc::new(Cell::new(false));
    let runner_done = runner_ended.clone();
    let (closed, closing) = oneshot::channel();
    let app = aktor_app(AktorAppSetup {
        on_failure: Box::new(|(_, report)| eprintln!("{report}")),
        on_close: Box::new(move |result| closed.send((result, in_order.get())).unwrap()),
        grace: AktorLimit::For(Duration::from_secs(5)),
        process: AktorProcess::KeepRunning,
    });
    let counter = AktorNew {
        name: "browser counter".into(),
        kind: AktorKind::BrowserLocal,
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
            before_each.set(before_each.get() + 1);
        })),
        ..AktorHooks::NONE
    });

    let counter = aktor_start(&app, counter)
        .await
        .er("start browser counter")?;

    let local = Rc::new(Cell::new(false));
    let done = local.clone();
    counter
        .spawn(async move { done.set(true) }, AktorAtStop::MustFinish)
        .await
        .er("spawn local job")?;
    assert!(local.get());

    let result = add(&counter, 2).await;
    if !Rc::ptr_eq(&result, &value) || result.get() != 2 {
        er_bail!("local state or output changed");
    }

    let (sender, mut results) = add::latest(&counter);
    sender.send(3);
    sender.send(5);

    let result = results.next().await.er("latest ended early")?;
    if result.get() != 7 {
        er_bail!("latest did not coalesce");
    }

    drop(wait(&counter, 20).push());

    interval.notified().await;
    if add(&counter, 0).await.get() != 8 || calls.get() < 4 {
        er_bail!("pushed call or owner hooks did not run");
    }

    let live = AktorNew {
        name: "live page runner".into(),
        kind: AktorKind::BrowserLocal,
        start: AktorStart::Ready(async || ()),
        end: async move |()| runner_done.set(true),
    };
    let runner = aktor_runner(AktorRunnerSetup::InApp {
        app: &app,
        on_close: AktorOnClose::ToApp,
    });
    let live = aktor_start(runner, live).await.er("start live runner")?;

    let closed = app.close_now().await;
    drop(live);
    let (notified, ordered) = closing.await.er("close notification")?;

    closed.er("browser runner and main cleanup")?;
    notified.er("browser cleanup notification")?;

    if !ordered {
        er_bail!("incorrect cleanup order in the browser");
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

fn page_task(name: &str) -> AktorTaskSetup<AktorTaskKind::BrowserLocal> {
    AktorTaskSetup {
        name: name.into(),
        kind: AktorTaskKind::BrowserLocal,
        stops: AktorStops::OnlyWithOwner,
        if_it_ends: AktorIfItEnds::OwnerCloses,
        at_stop: AktorAtStop::MustFinish,
    }
}

#[derive(Er)]
pub struct PageRunnerErr {
    pub msg: &'static str,
}
async fn page_runner() -> ErResult<bool, PageRunnerErr> {
    let app = crate::page_app(Duration::from_secs(5));

    let capture = aktor_runner(AktorRunnerSetup::InApp {
        app: &app,
        on_close: AktorOnClose::Return,
    });
    let page = AktorNew {
        name: "echo".into(),
        kind: AktorKind::BrowserLocal,
        start: AktorStart::Ready(async || ()),
        end: (),
    };
    let page = aktor_start(&capture, page).await.er("start echo")?;
    let camera = aktor_task(
        &capture,
        page_task("camera"),
        async move |stop| {
            stop.stopped().await;
            AktorDone(7_u32)
        },
        AktorReturn,
    );

    if echo(&page, 7).await.er("page runner call")? != 7 {
        er_bail!("expected 7 from echo");
    }

    let (input, mut results) = echo(&page, 7).latest();
    if results.next().await.er_flat().er("page runner latest")? != 7 {
        er_bail!("expected 7 from echo().latest()");
    }

    let (last, mut drained) = echo(&page, 8).latest();
    drop(last);
    if drained.next().await.er_flat().er("page runner drain")? != 8 {
        er_bail!("expected 8 after dropping the latest sender");
    }

    let ran = Rc::new(Cell::new(false));
    let job = ran.clone();
    page.spawn(async move { job.set(true) }, AktorAtStop::MustFinish)
        .await
        .er("spawn page runner job")?;

    if !ran.get() {
        er_bail!("page runner job did not run");
    }

    let closing = capture.close_now();
    let save = page.spawn(async {}, AktorAtStop::MustFinish);
    let refresh = page.spawn(async {}, AktorAtStop::CanBeCut).await;

    match refresh {
        Err((AktorWentError::Stopped, _)) => {}
        other => er_bail!("expected Stopped for a CanBeCut job during shutdown", other),
    }
    save.await
        .er("MustFinish save failed during runner shutdown")?;

    closing.await.er("page runner cleanup")?;

    if drained.next().await.is_some() {
        er_bail!("drained page session reported a runner failure");
    }

    if results.next().await != Some(Err(AktorRunnerEnded)) || results.next().await.is_some() {
        er_bail!("expected one AktorRunnerEnded error on the live stream");
    }
    drop(input);

    match camera.answer.await {
        Ok(7) => {}
        other => er_bail!("expected 7 from the camera task", format!("{other:?}")),
    }

    if echo(&page, 7).await != Err(AktorRunnerEnded) {
        er_bail!("expected AktorRunnerEnded from echo after shutdown");
    }

    let (late, mut refused) = echo::latest(&page);
    late.send(7);
    drop(late);
    if refused.next().await != Some(Err(AktorRunnerEnded)) {
        er_bail!("expected AktorRunnerEnded on a stream opened after shutdown");
    }

    let runner = aktor_runner(AktorRunnerSetup::InApp {
        app: &app,
        on_close: AktorOnClose::ToApp,
    });
    let failing = aktor_task(
        &runner,
        page_task("failing"),
        async move |_| Err::<u32, _>((7_u32, String::from("page work failed"))),
        AktorReturn,
    );

    match failing.answer.await {
        Err((AktorWentError::Failed(7), report)) if report.contains("page work failed") => {}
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

const BUDGET_CALLS: u32 = 4096;

#[derive(Er)]
pub enum BrowserBudgetErr {
    Run { kind: &'static str, stop: bool },
    TimerWaited { runs: Vec<(&'static str, bool)> },
}
async fn browser_budget() -> ErResult<(), BrowserBudgetErr> {
    let pool = bevy_tasks::TaskPool::new();
    let mut starved = Vec::new();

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
            let (started, entered) = oneshot::channel();
            let mut started = Some(started);
            let before = move |_: &mut Cell<u32>, _: AktorOperation| {
                counted.fetch_add(1, Ordering::Relaxed);

                // Slow down each call so the first timer can fire before all calls finish.
                for step in 0..10_000 {
                    std::hint::black_box(step);
                }

                if let Some(started) = started.take() {
                    started.send(()).unwrap();
                }
            };
            let end = async move |state: Cell<u32>| {
                cleanup.fetch_add(1, Ordering::Relaxed);

                if state.get() == BUDGET_CALLS {
                    Ok(())
                } else {
                    Err(((), String::from("actor did not finish all admitted calls")))
                }
            };

            macro_rules! busy {
                ($kind:expr) => {
                    AktorNew {
                        name: "browser budget".into(),
                        kind: $kind,
                        start: AktorStart::Ready(async || Cell::new(0)),
                        end,
                    }
                    .capacity(BUDGET_CALLS as usize)
                    .hooks(AktorHooks {
                        before_each: Some(Box::new(before)),
                        ..AktorHooks::NONE
                    })
                };
            }
            macro_rules! observe {
                ($busy:expr, $app:expr) => {{
                    for _ in 0..BUDGET_CALLS {
                        drop(increment($busy, 1).push());
                    }

                    observe_budget(|| $app.close_now(), entered, count, cleaned, stop)
                        .await
                        .er(run)?
                }};
            }
            macro_rules! check {
                ($kind:expr) => {{
                    let app = crate::page_app(Duration::from_secs(5));
                    let busy = aktor_start(&app, busy!($kind)).await.er(run)?;
                    observe!(&busy, app)
                }};
            }

            let observed = match mode {
                0 => check!(AktorKind::BrowserLocal),
                1 => check!(AktorKind::BevyLocal { executor: &pool }),
                2 => check!(AktorKind::BevyTask { executor: &pool }),
                _ => {
                    let busy = busy!(AktorKind::Local);
                    let app = aktor_local_app(AktorLocalAppSetup {
                        failure_ids: core::num::NonZeroU128::MIN,
                        on_failure: |(_, report)| crate::panic::log_error(&report),
                        clock: local::clock::Browser,
                        spawn: spawn_local,
                        start: async |app| app.start(busy, ()).await,
                        on_close: |_| {},
                        grace: AktorLimit::For(Duration::from_secs(5)),
                    })
                    .await
                    .er(run)?;
                    observe!(&app, app)
                }
            };

            if observed == BUDGET_CALLS {
                starved.push((name, stop));
            }
        }
    }

    if starved.is_empty() {
        return Ok(());
    }

    er_bail!(BrowserBudgetErr::timer_waited(starved))
}

#[derive(Er)]
pub enum ObserveBudgetErr {
    NotStarted,
    Cleanup { cleanups: u32 },
}
async fn observe_budget<F: Future<Output = AktorClosed>>(
    close: impl Fn() -> F,
    entered: oneshot::Receiver<()>,
    count: Arc<AtomicU32>,
    cleaned: Arc<AtomicU32>,
    stop: bool,
) -> ErResult<u32, ObserveBudgetErr> {
    entered.await.er(ObserveBudgetErr::not_started)?;
    TimeoutFuture::new(0).await;
    let observed = count.load(Ordering::Relaxed);

    if !stop {
        while count.load(Ordering::Relaxed) < BUDGET_CALLS {
            TimeoutFuture::new(0).await;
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
    gate: oneshot::Receiver<()>,
) -> Result<u32, oneshot::error::RecvError> {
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
    };

    let task_setup = AktorNew {
        name: "Bevy browser task".into(),
        kind: AktorKind::BevyTask { executor: &pool },
        start: AktorStart::Ready(async || Cell::new(0)),
        end: async |counter: Cell<u32>| {
            if counter.get() == 7 {
                Ok(())
            } else {
                Err(((), String::from("Bevy task lost admitted work")))
            }
        },
    };

    let app = crate::page_app(Duration::from_secs(5));
    let counter = aktor_start(&app, local_setup)
        .await
        .er("start Bevy local")?;
    let task = aktor_start(&app, task_setup).await.er("start Bevy task")?;

    if add(&counter, 2).await.get() != 2 || increment(&task, 2).await != 2 {
        er_bail!("expected both Bevy calls to return 2");
    }

    let (release, gate) = oneshot::channel();
    let reply = gated(&task, gate).push();

    if release.send(()).is_err() {
        er_bail!("Bevy operation was cancelled");
    }

    reply.await.er("Bevy task gate")?;

    let (input, mut output) = increment::latest(&task);
    input.send(4);

    app.close_now().await.er("Bevy browser cleanup")?;

    if output.next().await != Some(7) || output.next().await.is_some() {
        er_bail!("expected one result of 7 from the Bevy latest stream");
    }

    Ok(true)
}
