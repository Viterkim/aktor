use crate::browser::{empty_app, on_page, thread, thread_async};
use aktor::*;
use core::{
    cell::Cell,
    convert::Infallible,
    future::pending,
    sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
    time::Duration,
};
use er::*;
use std::{panic::AssertUnwindSafe, sync::Arc};
use tokio::sync::mpsc::unbounded_channel;
use wasm_bindgen::prelude::*;

#[wasm_bindgen(inline_js = r#"
let opened = 0;
const { Worker } = globalThis;

export function countWorkers() {
    opened = 0;
    globalThis.Worker = class extends Worker {
        constructor(...args) {
            super(...args);
            opened += 1;
        }
    };
}

export function openedWorkers() {
    globalThis.Worker = Worker;
    return opened;
}

export function closeItself() {
    self.close();
}
"#)]
extern "C" {
    #[wasm_bindgen(js_name = countWorkers)]
    fn count_workers();
    #[wasm_bindgen(js_name = openedWorkers)]
    fn opened_workers() -> u32;
    #[wasm_bindgen(js_name = closeItself)]
    fn close_itself();
}

thread_local! {
    static TASKS: Cell<u32> = const { Cell::new(0) };
}

fn task(name: &str, workers: usize) -> AktorTaskSetup {
    AktorTaskSetup {
        name: name.into(),
        kind: AktorTaskKind::BrowserShared { workers },
        stops: AktorStops::OnlyWithOwner,
        if_it_ends: AktorIfItEnds::OwnerGoesOn,
        at_stop: AktorAtStop::CanBeCut,
    }
}

#[wasm_bindgen]
pub async fn tasks() -> Result<(), JsValue> {
    AssertUnwindSafe(all_tasks()).await.er_report()?;
    Ok(())
}

#[derive(Er)]
struct TasksErr {
    msg: &'static str,
}
async fn all_tasks() -> ErResult<(), TasksErr> {
    share_workers().await?;
    if cfg!(panic = "unwind") {
        reuse_workers_after_panic().await?;
    }
    synchronous_end_on_closed_app().await?;
    worker_self_close().await?;
    stop_queued_tasks().await?;
    shared_worker_crash().await?;
    local_task_on_worker_crash().await
}

async fn share_workers() -> ErResult<(), TasksErr> {
    let app = empty_app();
    count_workers();

    let running: Vec<_> = (0..6)
        .map(|_| {
            aktor_task(
                &app,
                task("counts", 2),
                async |_| {
                    TASKS.set(TASKS.get() + 1);
                    let _ = aktor_browser_sleep(Duration::from_secs(5)).await;
                    AktorDone(TASKS.get())
                },
                AktorReturn,
            )
        })
        .collect();
    for task in running {
        match task.answer.await {
            Ok(3) => {}
            other => er_bail!(
                "six tasks aren't three on each worker",
                format!("{other:?}")
            ),
        }
    }

    let busy = aktor_task(
        &app,
        task("busy", 2),
        async |_| pending::<()>().await,
        |_| {},
    );
    for _ in 0..3 {
        let fails = async |_| Err::<(), _>(std::io::Error::other("no such film"));
        let fails = aktor_task(&app, task("fails", 2), fails, AktorReturn);
        let Err((AktorWentError::Failed(_), _)) = fails.answer.await else {
            er_bail!("a task lost its own error");
        };
    }
    drop(busy);

    let opened = opened_workers();
    if opened != 2 {
        er_bail!("wrong number of shared workers", opened.to_string());
    }

    let no_workers = aktor_task(&app, task("nobody", 0), async |_| {}, AktorReturn);
    match no_workers.answer.await {
        Err((AktorWentError::NeverRan, report)) if report.contains("workers") => {}
        other => er_bail!("ran without a worker", format!("{other:?}")),
    }

    let stopped = aktor_task(
        &app,
        task("stopped", 2),
        async |_| pending::<()>().await,
        AktorReturn,
    );
    drop(stopped.handle.close_now());
    match stopped.answer.await {
        Err((AktorWentError::Stopped, _)) => {}
        other => er_bail!("a task ignored its stop", format!("{other:?}")),
    }

    app.close_now().await.er("close app")?;
    Ok(())
}

async fn reuse_workers_after_panic() -> ErResult<(), TasksErr> {
    let app = empty_app();
    let (started, mut running) = unbounded_channel();
    count_workers();

    let long = |app: &AktorMain| {
        let started = started.clone();
        let body = async move |_| {
            let _ = started.send(());
            pending::<()>().await;
        };
        aktor_task(app, task("long", 2), body, |_| {})
    };
    for _ in 0..3 {
        for _ in 0..2 {
            drop(long(&app));
            running.recv().await.er("a long task never ran")?;
        }
        for _ in 0..2 {
            let broken = async |_| -> Infallible { panic!("bad download") };
            let broken = aktor_task(&app, task("broken", 2), broken, AktorReturn);
            let Err((AktorWentError::Crashed, _)) = broken.answer.await else {
                er_bail!("a panic isn't a crash");
            };
        }
    }

    let opened = opened_workers();
    app.close_now().await.er("close app")?;
    if opened != 2 {
        er_bail!("panics opened more workers", opened.to_string());
    }
    Ok(())
}

async fn synchronous_end_on_closed_app() -> ErResult<(), TasksErr> {
    let app = empty_app();
    app.close_now().await.er("close app")?;

    let ended = Arc::new(AtomicUsize::new(0));
    let end = || {
        let ended = ended.clone();
        move |_: AktorWent| {
            ended.fetch_add(1, SeqCst);
        }
    };
    let local = AktorTaskLocalSetup {
        name: "late".into(),
        kind: AktorTaskLocalKind::Browser,
        stops: AktorStops::OnlyWithOwner,
        if_it_ends: AktorIfItEnds::OwnerGoesOn,
        at_stop: AktorAtStop::CanBeCut,
    };

    let _thread = aktor_thread(&app, thread("late", AktorAtStop::CanBeCut), |_| {}, end());
    let async_setup = thread_async("late", AktorAtStop::CanBeCut);
    let _thread_async = aktor_thread_async(&app, async_setup, async |_| {}, end());
    let _task = aktor_task(&app, task("late", 2), async |_| {}, end());
    let _local = aktor_task_local(&app, local, async |_| {}, end());

    match ended.load(SeqCst) {
        4 => Ok(()),
        ended => er_bail!("`end` came after the call", ended.to_string()),
    }
}

async fn worker_self_close() -> ErResult<(), TasksErr> {
    let app = empty_app();
    let closes = aktor_thread_async(
        &app,
        thread_async("closes itself", AktorAtStop::CanBeCut),
        async |_| {
            close_itself();
            pending::<()>().await
        },
        AktorReturn,
    );

    match closes.answer.await {
        Err((AktorWentError::Crashed, report)) if report.contains("self.close()") => {}
        other => er_bail!("nobody heard of it", format!("{other:?}")),
    }
    app.close_now().await.er("close app")?;
    Ok(())
}

async fn stop_queued_tasks() -> ErResult<(), TasksErr> {
    let app = empty_app();
    let release = Arc::new(AtomicBool::new(false));
    let (started, mut running) = unbounded_channel();

    let held = release.clone();
    let hog = async move |_| {
        let _ = started.send(());
        while !held.load(SeqCst) {
            core::hint::spin_loop();
        }
    };
    drop(aktor_task(&app, task("hog", 1), hog, |_| {}));
    running.recv().await.er("the hog never ran")?;

    let queued = |app: &AktorMain| aktor_task(app, task("queued", 1), async |_| {}, AktorReturn);
    let from_page = queued(&app);
    let inside = app.clone();
    let starter = aktor_thread_async(
        &app,
        thread_async("starter", AktorAtStop::MustFinish),
        async move |_| AktorDone(queued(&inside)),
        AktorReturn,
    );
    let Ok(from_worker) = starter.answer.await else {
        er_bail!("the starter broke");
    };

    for queued in [from_page, from_worker] {
        drop(queued.handle.close_now());
        match queued.answer.await {
            Err((AktorWentError::Stopped, _)) => {}
            other => er_bail!("a queued task ignored its stop", format!("{other:?}")),
        }
    }
    release.store(true, SeqCst);
    app.close_now().await.er("close app")?;
    Ok(())
}

async fn shared_worker_crash() -> ErResult<(), TasksErr> {
    let app = empty_app();
    let ends = Arc::new(AtomicUsize::new(0));
    let (notify, mut ended) = unbounded_channel();
    let (started, mut running) = unbounded_channel();

    for name in ["one", "two", "three"] {
        let (ends, notify, started) = (ends.clone(), notify.clone(), started.clone());
        drop(aktor_task(
            &app,
            task(name, 1),
            async move |_| {
                let _ = started.send(());
                pending::<()>().await;
            },
            move |went| {
                ends.fetch_add(1, SeqCst);
                let _ = notify.send((on_page(), went));
            },
        ));
    }
    for _ in 0..3 {
        running.recv().await.er("a task never ran")?;
    }

    let traps = aktor_task(
        &app,
        task("traps", 1),
        async |_| -> Infallible { core::arch::wasm32::unreachable() },
        AktorReturn,
    );
    match traps.answer.await {
        Err((AktorWentError::Crashed, _)) => {}
        other => er_bail!("a trap isn't a crash", format!("{other:?}")),
    }
    for _ in 0..3 {
        match ended.recv().await {
            Some((true, AktorWent::Crashed(report))) if report.contains("unreachable") => {}
            other => er_bail!("a neighbour lost its `end`", format!("{other:?}")),
        }
    }

    let after = aktor_task(&app, task("after", 1), async |_| {}, AktorReturn);
    if after.answer.await != Ok(()) {
        er_bail!("no worker for the task after a crash");
    }

    app.close_now().await.er("close app")?;
    let count = ends.load(SeqCst);
    if count != 3 {
        er_bail!("an `end` ran twice", count.to_string());
    }
    Ok(())
}

async fn local_task_on_worker_crash() -> ErResult<(), TasksErr> {
    let app = empty_app();
    let inside = app.clone();
    let (notify, mut ended) = unbounded_channel();

    let worker = aktor_task(
        &app,
        task("worker", 1),
        async move |_| {
            let local = AktorTaskLocalSetup {
                name: "local".into(),
                kind: AktorTaskLocalKind::Browser,
                stops: AktorStops::OnlyWithOwner,
                if_it_ends: AktorIfItEnds::OwnerGoesOn,
                at_stop: AktorAtStop::CanBeCut,
            };
            drop(aktor_task_local(
                &inside,
                local,
                async |_| pending::<()>().await,
                move |went| drop(notify.send((on_page(), went))),
            ));

            let _ = aktor_browser_sleep(Duration::from_millis(20)).await;
            core::arch::wasm32::unreachable()
        },
        |_: AktorWent| {},
    );
    worker.wait_until_closed().await;

    match ended.recv().await {
        Some((true, AktorWent::Crashed(_))) => {}
        other => er_bail!("a local task lost its `end`", format!("{other:?}")),
    }
    app.close_now().await.er("close app")?;
    Ok(())
}
