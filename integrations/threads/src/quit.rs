use crate::browser::thread_async;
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

type App = AktorMain<Aktor<()>>;

async fn open(grace: Duration) -> ErResult<(App, mpsc::UnboundedReceiver<String>), QuitErr> {
    let (tell, heard) = mpsc::unbounded_channel();
    let actor = AktorNew {
        name: "jobs".into(),
        kind: AktorKind::BrowserThread,
        start: AktorStart::Ready(async || ()),
        end: (),
    };
    let app = aktor_main(AktorMainSetup {
        start: async |app| app.start(actor, ()).await,
        on_failure: Box::new(move |(_, report)| drop(tell.send(report))),
        on_close: Box::new(|_| {}),
        grace: AktorLimit::For(grace),
        process: AktorProcess::KeepRunning,
    });

    Ok((app.await.er("start the app")?, heard))
}

async fn quit(app: &App, window: bool) -> AktorClosed {
    if !window {
        return app.close_now().await;
    }

    let setup = AktorTaskLocalSetup {
        name: "window".into(),
        kind: AktorTaskLocalKind::Browser,
        stops: AktorStops::OnlyWithOwner,
        if_it_ends: AktorIfItEnds::OwnerCloses,
        at_stop: AktorAtStop::CanBeCut,
    };
    aktor_task_local(app, setup, async |_| (), AktorToApp);
    app.closed().await
}

fn load(app: &impl AktorOwner) -> AktorWork {
    let setup = thread_async("load", AktorAtStop::CanBeCut);
    aktor_thread_async(app, setup, async |_| pending::<()>().await, AktorReturn)
}

async fn stopped_job_is_gone() -> ErResult<(), QuitErr> {
    let (app, _heard) = open(Duration::from_secs(5)).await?;
    let (hold, mut held) = oneshot::channel::<()>();
    let job = async move {
        let _hold = hold;
        pending::<()>().await
    };
    let job = app.spawn(job, AktorAtStop::MustFinish);

    job.stop();
    let went = job.await;
    if !matches!(went, Err((AktorWentError::Stopped, _))) {
        er_bail!("a stopped job didn't say so", format!("{went:?}"));
    }
    if held.try_recv() != Err(oneshot::error::TryRecvError::Closed) {
        er_bail!("a stopped job answered before it was gone");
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
        let (app, mut heard) = open(Duration::from_secs(5)).await?;
        let load = load(&app);
        let save = async move {
            let stopped = load.answer.await;
            drop(load.handle);
            if own { disk_full() } else { stopped }
        };
        drop(app.spawn(save, at_stop));

        let closed = quit(&app, window).await;
        drop(app);
        let told = heard.recv().await;
        if closed.is_err() != fails || told.is_some() != tells {
            let got = format!("{at_stop:?}, own {own}, window {window}: {closed:?}, {told:?}");
            er_bail!("the wrong one heard an error at the quit", got);
        }
    }
    Ok(())
}

async fn main_waits(window: bool) -> ErResult<(), QuitErr> {
    let slow = || std::thread::sleep(Duration::from_millis(400));

    for own in [false, true] {
        let (app, mut heard) = open(Duration::from_secs(5)).await?;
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
            er_bail!("the quit waited for a load nobody needs");
        }

        drop(app);
        let told = heard.recv().await;
        let loud = closed.is_err() || told.is_some();
        if loud != own {
            let got = format!("own {own}, window {window}: {closed:?}, {told:?}");
            er_bail!("main's error at the quit went wrong", got);
        }
    }
    Ok(())
}

async fn jobs_stop_first(window: bool) -> ErResult<(), QuitErr> {
    let (app, _heard) = open(Duration::from_secs(2)).await?;
    let (hold, held) = oneshot::channel::<()>();
    let refresh = async move {
        let _hold = hold;
        pending::<()>().await
    };
    drop(app.spawn(refresh, AktorAtStop::CanBeCut));

    let setup = AktorThreadAsyncSetup {
        stops: AktorStops::OnlyWithOwner,
        ..thread_async("waits for the refresh", AktorAtStop::MustFinish)
    };
    aktor_thread_async(&app, setup, async move |_| drop(held.await), AktorToApp);
    let _ = aktor_browser_sleep(Duration::from_millis(50)).await;

    quit(&app, window)
        .await
        .er("a refresh used up the grace of somebody else")
}

async fn a_runner_closes() -> ErResult<(), QuitErr> {
    for next_door in [false, true] {
        let (app, mut heard) = open(Duration::from_secs(5)).await?;
        let actor = AktorNew {
            name: "tab".into(),
            kind: AktorKind::BrowserThread,
            start: AktorStart::Ready(async || ()),
            end: (),
        };
        let setup = AktorRunnerSetup {
            start: async |runner: &AktorRunnerStarting| runner.start(actor, ()).await,
            on_close: AktorOnClose::Return,
        };
        let tab = aktor_runner(&app, setup).await.er("open the tab")?;

        let load = load(&tab);
        let watch = async move {
            let stopped = load.answer.await;
            drop(load.handle);
            stopped
        };
        if next_door {
            drop(app.spawn(watch, AktorAtStop::MustStart));
        } else {
            drop(tab.spawn(watch, AktorAtStop::MustStart));
        }

        tab.close_now().await.er("close the tab")?;
        if next_door {
            heard.recv().await.er("nobody heard the job next door")?;
        }
        app.close_now().await.er("close the app")?;
        drop(app);
        if let Some(report) = heard.recv().await {
            er_bail!("closing a tab told the app about its stops", report);
        }
    }
    Ok(())
}

async fn grace_runs_out() -> ErResult<(), QuitErr> {
    let (app, _heard) = open(Duration::from_millis(50)).await?;
    let jobs: Vec<_> = (0..8)
        .map(|_| {
            let alive = Arc::new(());
            let held = Arc::downgrade(&alive);
            let job = async move {
                let _alive = alive;
                pending::<()>().await
            };
            (app.spawn(job, AktorAtStop::MustFinish), held)
        })
        .collect();

    let closing = app.close_now();
    for (job, held) in jobs {
        let went = job.await;
        let running = matches!(went, Err((AktorWentError::StillRunning, _)));
        if went.is_ok() || (!running && held.upgrade().is_some()) {
            er_bail!("a cut job answered before it was gone", format!("{went:?}"));
        }
    }
    drop(closing.await);
    Ok(())
}

async fn stuck_actor() -> ErResult<(), QuitErr> {
    for at_stop in [AktorAtStop::CanBeCut, AktorAtStop::MustFinish] {
        let (app, _heard) = open(Duration::from_millis(50)).await?;
        let (enter, entered) = oneshot::channel();
        let stuck = async move {
            let _ = enter.send(());
            std::thread::sleep(Duration::from_millis(500));
        };
        let stuck = app.spawn(stuck, at_stop);
        let behind = app.spawn(pending::<()>(), at_stop);
        entered.await.er("the job never ran")?;

        let closing = app.close_now();
        for job in [stuck, behind] {
            let went = job.await;
            if !matches!(went, Err((AktorWentError::StillRunning, _))) {
                er_bail!("a stuck job isn't gone", format!("{at_stop:?} {went:?}"));
            }
        }
        drop(closing.await);
    }
    Ok(())
}
