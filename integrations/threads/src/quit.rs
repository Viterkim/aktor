use crate::browser::thread_task;
use aktor::*;
use core::{future::pending, time::Duration};
use er::*;
use std::{panic::AssertUnwindSafe, sync::Arc};
use tokio::sync::{mpsc, oneshot};
use wasm_bindgen::prelude::*;

#[wasm_bindgen]
pub async fn quits() -> Result<(), JsValue> {
    Ok(AssertUnwindSafe(all_quits()).await.er_report()?)
}

#[derive(Er)]
struct QuitErr {
    msg: &'static str,
}
async fn all_quits() -> ErResult<(), QuitErr> {
    stopped_job_is_gone().await?;
    for window in [false, true] {
        errors_at_the_quit(window).await?;
        main_waits(window).await?;
        jobs_stop_first(window).await?;
    }
    a_runner_closes().await?;
    grace_runs_out().await?;
    stuck_actor().await?;
    Ok(())
}

#[derive(Er)]
struct DiskFull;

fn disk_full() -> Result<(), (AktorWentError, String)> {
    Err((AktorWentError::Crashed, er_new!(DiskFull).er_split().1))
}

type Opened = (Aktor<()>, AktorApp, mpsc::UnboundedReceiver<String>);

async fn open(grace: Duration) -> ErResult<Opened, QuitErr> {
    let (tell, heard) = mpsc::unbounded_channel();
    let app = aktor_app(AktorAppSetup {
        on_failure: Box::new(move |(_, report)| drop(tell.send(report))),
        on_close: Box::new(|_| {}),
        grace: AktorLimit::For(grace),
        process: AktorProcess::KeepRunning,
    });
    let actor = AktorNew {
        name: "jobs".into(),
        kind: AktorKind::BrowserThread,
        start: AktorStart::Ready(async || ()),
        end: (),
    };
    let actor = aktor_start(&app, actor).await.er("start the actor")?;

    Ok((actor, app, heard))
}

async fn quit(app: &AktorApp, window: bool) -> AktorClosed {
    if !window {
        return app.close_now().await;
    }

    let setup = AktorTaskSetup {
        name: "window".into(),
        kind: AktorTaskKind::BrowserLocal,
        stops: AktorStops::OnlyWithOwner,
        if_it_ends: AktorIfItEnds::OwnerCloses,
        at_stop: AktorAtStop::CanBeCut,
    };
    aktor_task(app, setup, async |_| (), AktorToApp);
    app.closed().await
}

fn load(app: &impl AktorOwner) -> AktorWork {
    let setup = thread_task("load", AktorAtStop::CanBeCut);
    aktor_task(app, setup, async |_| pending::<()>().await, AktorReturn)
}

async fn stopped_job_is_gone() -> ErResult<(), QuitErr> {
    let (actor, app, _heard) = open(Duration::from_secs(5)).await?;
    let (hold, mut held) = oneshot::channel::<()>();
    let job = async move {
        let _hold = hold;
        pending::<()>().await
    };
    let job = actor.spawn(job, AktorAtStop::MustFinish);

    job.stop();
    let went = job.await;
    if !matches!(went, Err((AktorWentError::Stopped, _))) {
        er_bail!("expected Stopped after job.stop()", format!("{went:?}"));
    }
    if held.try_recv() != Err(oneshot::error::TryRecvError::Closed) {
        er_bail!("job reported Stopped before dropping its sender");
    }

    app.close_now().await.er("close after a stopped job")
}

async fn errors_at_the_quit(window: bool) -> ErResult<(), QuitErr> {
    use AktorAtStop::{MustFinish, MustStart};

    for (at_stop, own, fails, tells) in [
        (MustStart, false, false, false),
        (MustStart, true, false, true),
        (MustFinish, false, true, false),
        (MustFinish, true, true, false),
    ] {
        let (actor, app, mut heard) = open(Duration::from_secs(5)).await?;
        let load = load(&app);
        let save = async move {
            let stopped = load.answer.await;
            drop(load.handle);
            if own { disk_full() } else { stopped }
        };
        drop(actor.spawn(save, at_stop));

        let closed = quit(&app, window).await;
        drop((actor, app));
        let told = heard.recv().await;
        if closed.is_err() != fails || told.is_some() != tells {
            let got = format!("{at_stop:?}, own {own}, window {window}: {closed:?}, {told:?}");
            er_bail!(
                "unexpected shutdown result or on_failure report for the save job",
                got
            );
        }
    }
    Ok(())
}

async fn main_waits(window: bool) -> ErResult<(), QuitErr> {
    let slow = || std::thread::sleep(Duration::from_millis(400));

    for own in [false, true] {
        let (actor, app, mut heard) = open(Duration::from_secs(5)).await?;
        let load = aktor_blocking(&app, "load", AktorAtStop::CanBeCut, slow);
        let _ = aktor_browser_sleep(Duration::from_millis(100)).await;

        let limit = AktorInstant::now() + Duration::from_millis(300);
        let closing = quit(&app, window);
        let main = async {
            let left = load.await;
            let result = if own { disk_full() } else { left };
            app.close_with(result).await
        };
        let (_, closed) = futures_util::future::join(closing, main).await;
        if AktorInstant::now() > limit {
            er_bail!("shutdown exceeded 300 ms with a CanBeCut load");
        }

        drop((actor, app));
        let told = heard.recv().await;
        let loud = closed.is_err() || told.is_some();
        if loud != own {
            let got = format!("own {own}, window {window}: {closed:?}, {told:?}");
            er_bail!(
                "expected main to report only the disk error during shutdown",
                got
            );
        }
    }
    Ok(())
}

async fn jobs_stop_first(window: bool) -> ErResult<(), QuitErr> {
    let (actor, app, _heard) = open(Duration::from_secs(2)).await?;
    let (hold, held) = oneshot::channel::<()>();
    let refresh = async move {
        let _hold = hold;
        pending::<()>().await
    };
    drop(actor.spawn(refresh, AktorAtStop::CanBeCut));

    let setup = AktorTaskSetup {
        stops: AktorStops::OnlyWithOwner,
        ..thread_task("waits for the refresh", AktorAtStop::MustFinish)
    };
    aktor_task(&app, setup, async move |_| drop(held.await), AktorToApp);
    let _ = aktor_browser_sleep(Duration::from_millis(50)).await;

    quit(&app, window)
        .await
        .er("shutdown failed while a MustFinish thread waited for the refresh job to stop")
}

async fn a_runner_closes() -> ErResult<(), QuitErr> {
    for owned_by_app in [false, true] {
        let (actor, app, mut heard) = open(Duration::from_secs(5)).await?;
        let tab = AktorNew {
            name: "tab".into(),
            kind: AktorKind::BrowserThread,
            start: AktorStart::Ready(async || ()),
            end: (),
        };
        let runner = aktor_runner(AktorRunnerSetup::InApp {
            app: &app,
            on_close: AktorOnClose::Return,
        });
        let tab = aktor_start(runner, tab).await.er("open the tab")?;

        let load = load(&tab);
        let watch = async move {
            let stopped = load.answer.await;
            drop(load.handle);
            stopped
        };
        if owned_by_app {
            drop(actor.spawn(watch, AktorAtStop::MustStart));
        } else {
            drop(tab.spawn(watch, AktorAtStop::MustStart));
        }

        tab.close_now().await.er("close the tab")?;
        if owned_by_app {
            heard
                .recv()
                .await
                .er("on_failure missed the app job's error after the tab closed")?;
        }
        app.close_now().await.er("close the app")?;
        drop((actor, app));
        if let Some(report) = heard.recv().await {
            er_bail!(
                "unexpected app failure report after closing the tab",
                report
            );
        }
    }
    Ok(())
}

async fn grace_runs_out() -> ErResult<(), QuitErr> {
    let (actor, app, _heard) = open(Duration::from_millis(50)).await?;
    let jobs: Vec<_> = (0..8)
        .map(|_| {
            let alive = Arc::new(());
            let held = Arc::downgrade(&alive);
            let job = async move {
                let _alive = alive;
                pending::<()>().await
            };
            (actor.spawn(job, AktorAtStop::MustFinish), held)
        })
        .collect();

    let closing = app.close_now();
    for (job, held) in jobs {
        let went = job.await;
        let running = matches!(went, Err((AktorWentError::StillRunning, _)));
        if went.is_ok() || (!running && held.upgrade().is_some()) {
            er_bail!(
                "expected a dropped job or StillRunning after timeout",
                format!("{went:?}")
            );
        }
    }
    drop(closing.await);
    Ok(())
}

async fn stuck_actor() -> ErResult<(), QuitErr> {
    for at_stop in [AktorAtStop::CanBeCut, AktorAtStop::MustFinish] {
        let (actor, app, _heard) = open(Duration::from_millis(50)).await?;
        let (enter, entered) = oneshot::channel();
        let stuck = async move {
            let _ = enter.send(());
            std::thread::sleep(Duration::from_millis(500));
        };
        let stuck = actor.spawn(stuck, at_stop);
        let behind = actor.spawn(pending::<()>(), at_stop);
        entered.await.er("the job never ran")?;

        let closing = app.close_now();
        for job in [stuck, behind] {
            let went = job.await;
            if !matches!(went, Err((AktorWentError::StillRunning, _))) {
                er_bail!(
                    "expected StillRunning for blocked jobs",
                    format!("{at_stop:?} {went:?}")
                );
            }
        }
        drop(closing.await);
    }
    Ok(())
}
