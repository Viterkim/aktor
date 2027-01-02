use super::*;
use er::*;
use std::{
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::SeqCst},
    },
};

#[derive(Er)]
pub struct DeviceLost;

async fn lose_device() -> ErResult<(), DeviceLost> {
    er_bail!(())
}

#[tokio::test]
async fn stop() -> ErTest {
    let parent = support::test_app(Duration::from_secs(1));
    let runner = support::test_runner(&parent);
    let capture = aktor_task(
        &runner,
        task_setup("capture", AktorTaskKind::TokioThread, AktorAtStop::CanBeCut),
        async |_| {
            let _local = Rc::new(42_u32);
            core::future::pending::<()>().await
        },
        AktorReturn,
    );

    runner.close_now().await.er_test()?;
    assert!(matches!(
        capture.answer.await,
        Err((AktorWentError::Stopped, _))
    ));

    parent.close_now().await.er_test()?;
    Ok(())
}

#[tokio::test]
async fn slow_stops() -> ErTest {
    let app = support::test_app(Duration::from_secs(1));
    let runner = support::test_runner(&app);
    let (report, mut slow) = tokio::sync::mpsc::unbounded_channel();
    aktor_on_slow_stop(&app, Duration::from_millis(10), move |work| {
        report.send(work.name).unwrap();
    });

    let (release, held) = tokio::sync::watch::channel(());
    let start = |name| {
        let setup = AktorTaskSetup {
            stops: AktorStops::WhenDropped,
            if_it_ends: AktorIfItEnds::OwnerGoesOn,
            ..task_setup(
                name,
                AktorTaskKind::Tokio(Handle::current()),
                AktorAtStop::MustFinish,
            )
        };
        let mut held = held.clone();
        let run = async move |_| {
            let _ = held.changed().await;
        };
        aktor_task(&runner, setup, run, AktorToApp)
    };
    let speaker = start("speaker");
    let _save = start("save");

    let wait = Duration::from_secs(2);
    drop(speaker);
    let first = tokio::time::timeout(wait, slow.recv()).await?;

    let closing = app.close_now();
    let second = tokio::time::timeout(wait, slow.recv()).await?;

    drop(release);
    closing.await.er_test()?;
    assert_eq!(
        [first.as_deref(), second.as_deref()],
        [Some("speaker"), Some("save")]
    );
    Ok(())
}

#[tokio::test]
async fn typed_error() -> ErTest {
    let app = support::test_app(Duration::from_secs(1));
    let runner = support::test_runner(&app);
    let encoder = aktor_task(
        &runner,
        task_setup(
            "encoder",
            AktorTaskKind::Tokio(Handle::current()),
            AktorAtStop::CanBeCut,
        ),
        async |_| lose_device().await,
        AktorReturn,
    );

    let went = encoder.answer.await;
    assert!(matches!(went, Err((AktorWentError::Failed(DeviceLost), _))));
    app.close_now().await.er_test()?;
    Ok(())
}

#[tokio::test]
async fn result_waits_after_drop() -> ErTest {
    let app = support::test_app(Duration::from_secs(1));
    let setup = AktorTaskSetup {
        stops: AktorStops::WhenDropped,
        if_it_ends: AktorIfItEnds::OwnerGoesOn,
        ..task_setup(
            "capture",
            AktorTaskKind::TokioThread,
            AktorAtStop::MustFinish,
        )
    };
    let capture = aktor_task(
        &app,
        setup,
        async |stop: AktorStopping| {
            stop.stopped().await;
            ErOk::<_, DeviceLost>(42_u32)
        },
        AktorReturn,
    );

    let waiter = tokio::spawn(capture.answer);
    drop(capture.handle);

    let went = tokio::time::timeout(Duration::from_secs(5), waiter).await??;
    assert!(matches!(went, Ok(42)));

    app.close_now().await.er_test()?;
    Ok(())
}

#[tokio::test]
async fn spawn_while_closing() -> ErTest {
    let (entered, ending) = tokio::sync::oneshot::channel();
    let (release, held) = std::sync::mpsc::channel();
    let cache = AktorNew {
        name: "cache".into(),
        kind: AktorKind::TokioThread,
        start: AktorStart::Ready(async || ()),
        end: (),
    };
    let flush = AktorNew {
        name: "flush".into(),
        kind: AktorKind::TokioThread,
        start: AktorStart::Ready(async || ()),
        end: move |()| {
            entered.send(()).unwrap();
            held.recv().unwrap();
        },
    };
    let parent = support::test_app(Duration::from_secs(1));
    let runner = support::test_runner(&parent);
    let cache = aktor_start(&runner, cache).await.er_test()?;
    let _flush = aktor_start(&runner, flush).await.er_test()?;

    let closing = runner.close_now();
    ending.await.er_test()?;

    let refresh = cache.spawn(async {}, AktorAtStop::CanBeCut);
    assert!(matches!(refresh.await, Err((AktorWentError::Stopped, _))));
    let save = cache.spawn(async { AktorDone(85) }, AktorAtStop::MustFinish);

    release.send(()).er_test()?;
    assert_eq!(save.await.er_test()?, 85);
    closing.await.er_test()?;
    parent.close_now().await.er_test()?;
    Ok(())
}

#[tokio::test]
async fn sibling_errors() -> ErTest {
    let (release, released) = tokio::sync::oneshot::channel();
    let second = AktorNew {
        name: "encoder".into(),
        kind: AktorKind::TokioTask {
            runtime: tokio::runtime::Handle::current(),
        },
        start: AktorStart::Ready(async || ()),
        end: |()| Err::<(), _>(("device lost", String::from("device lost"))),
    };
    let parent = support::test_app(Duration::from_secs(1));
    let app = support::test_runner(&parent);
    let first = aktor_task(
        &app,
        task_setup("encoder", AktorTaskKind::TokioThread, AktorAtStop::CanBeCut),
        async move |_| {
            released.await.unwrap();
            lose_device().await
        },
        AktorReturn,
    );
    aktor_start(&app, second).await.er_test()?;
    release.send(()).er_test()?;

    drop(first.answer.await);
    let report = app.closed().await.unwrap_err().1;
    assert!(
        report.contains("DeviceLost") && report.contains("device lost"),
        "{report}"
    );

    parent.close_now().await.er_test()?;
    Ok(())
}

#[tokio::test]
async fn panics() -> ErTest {
    let app = support::test_app(Duration::from_secs(1));
    let runner = support::test_runner(&app);
    let decoder = aktor_task(
        &runner,
        task_setup(
            "decoder",
            AktorTaskKind::Tokio(Handle::current()),
            AktorAtStop::CanBeCut,
        ),
        async |_| -> Result<(), DeviceLost> { panic!("decoder exploded") },
        AktorReturn,
    );

    assert!(matches!(
        decoder.answer.await,
        Err((AktorWentError::Crashed, _))
    ));
    let report = runner.closed().await.unwrap_err().1;
    assert!(report.contains("decoder exploded"), "{report}");

    app.close_now().await.er_test()?;
    Ok(())
}

#[tokio::test]
async fn drop_stops_runner() -> ErTest {
    let (done, ended) = tokio::sync::oneshot::channel();
    let parent = support::test_app(Duration::from_secs(1));
    let actor = AktorNew {
        name: "transient".into(),
        kind: AktorKind::TokioThread,
        start: AktorStart::Ready(async || ()),
        end: move |()| done.send(()).unwrap(),
    };

    let runner = aktor_start(support::test_runner(&parent), actor)
        .await
        .er_test()?;
    drop(runner);
    tokio::time::timeout(Duration::from_secs(2), ended)
        .await?
        .er_test()?;
    parent.close_now().await.er_test()?;
    Ok(())
}

#[tokio::test]
async fn reports_late_flush() -> ErTest {
    let parent = support::test_app(Duration::from_secs(1));
    let (sent, report) = tokio::sync::oneshot::channel();
    let actor = AktorNew {
        name: "gpu".into(),
        kind: AktorKind::TokioThread,
        start: AktorStart::Ready(async || ()),
        end: async |()| {
            tokio::task::yield_now().await;
            Err::<(), _>(((), String::from("late flush failed")))
        },
    };

    let runner = aktor_runner(AktorRunnerSetup::InApp {
        app: &parent,
        on_close: AktorOnClose::Tell(Box::new(move |closed| sent.send(closed).unwrap())),
    });
    let gpu = aktor_start(runner, actor).await.er_test()?;

    let closed = gpu.closed();
    drop(gpu);
    let report = report.await.er_test()?.unwrap_err().1;
    assert!(report.contains("late flush failed"), "{report}");
    drop(closed.await);
    parent.close_now().await.er_test()?;
    Ok(())
}

#[tokio::test]
async fn leave_after_blocking_call() -> ErTest {
    let app = support::test_app(Duration::from_secs(1));
    let runner = support::test_runner(&app);
    let (release, released) = std::sync::mpsc::channel::<()>();
    let (owner, owner_dropped) = tokio::sync::oneshot::channel::<()>();
    let (entered, blocking) = tokio::sync::oneshot::channel();
    let ends = Arc::new(AtomicUsize::new(0));

    let ended = ends.clone();
    let gpu = aktor_task(
        &runner,
        task_setup("gpu", AktorTaskKind::TokioThread, AktorAtStop::CanBeCut),
        async move |_| {
            let _owner = owner;
            entered.send(()).unwrap();
            let _ = released.recv();
            ErOk::<_, DeviceLost>(7_u32)
        },
        move |went| {
            ended.fetch_add(1, SeqCst);
            AktorReturn(went)
        },
    );
    blocking.await.er_test()?;

    assert_eq!(gpu.handle.close_now().await, AktorGone::StillRunning);
    let (error, report) = runner.close_now().await.unwrap_err();
    assert_eq!(error.still_running, ["gpu"], "{report}");
    assert!(matches!(
        gpu.answer.await,
        Err((AktorWentError::StillRunning, _))
    ));

    drop(release);
    assert!(
        tokio::time::timeout(Duration::from_secs(2), owner_dropped)
            .await?
            .is_err()
    );
    drop(app.close_now().await);
    assert_eq!(ends.load(SeqCst), 1);
    Ok(())
}

#[tokio::test]
async fn blocked_body_and_end() -> ErTest {
    let app = support::test_app(Duration::from_secs(1));
    let runner = support::test_runner(&app);
    let (release, released) = std::sync::mpsc::channel::<()>();
    let (release_end, end_blocked) = std::sync::mpsc::channel::<()>();
    let (entered, blocking) = tokio::sync::oneshot::channel();

    let gpu = aktor_task(
        &runner,
        task_setup("gpu", AktorTaskKind::TokioThread, AktorAtStop::CanBeCut),
        async move |_| {
            entered.send(()).unwrap();
            let _ = released.recv();
        },
        move |_| {
            let _ = end_blocked.recv();
        },
    );
    blocking.await.er_test()?;

    let (error, report) = runner.close_now().await.unwrap_err();
    assert_eq!(error.still_running, ["gpu"], "{report}");

    drop((release, release_end));
    gpu.wait_until_closed().await;
    Ok(())
}

#[cfg(feature = "testing")]
#[tokio::test]
async fn app_closes_runners_before_database() -> ErTest {
    let (saved, rows) = tokio::sync::oneshot::channel();
    let actor = AktorNew {
        name: "database".into(),
        kind: AktorKind::TokioThread,
        start: AktorStart::Ready(async || 0u32),
        end: move |rows| saved.send(rows).unwrap(),
    };

    let app = support::test_app(Duration::from_secs(1));
    let db = aktor_start(&app, actor).await.er_test()?;
    let writer = AktorNew {
        name: "writer".into(),
        kind: AktorKind::TokioTask {
            runtime: Handle::current(),
        },
        start: AktorStart::Ready(async || ()),
        end: async move |_| {
            tokio::spawn(async move { call(&db, async |rows| *rows += 1).await })
                .await
                .unwrap();
        },
    };
    let writer = aktor_start(support::test_runner(&app), writer)
        .await
        .er_test()?;

    app.close_now().await.er_test()?;
    assert_eq!(rows.await.er_test()?, 1);
    drop(writer);

    Ok(())
}

#[tokio::test]
async fn refuses_start_after_close() -> ErTest {
    let app = support::test_app(Duration::from_secs(1));
    app.close_now().await.er_test()?;

    let actor = support::thread_definition((), 1);
    let rejected = aktor_start(support::test_runner(&app), actor).await;
    assert!(matches!(rejected, Err((AktorStartError::Stopped, _))));
    Ok(())
}

#[tokio::test]
async fn main_reports_both_stuck_jobs() -> ErTest {
    let app = support::test_app(Duration::from_secs(1));
    let (release_first, first_gate) = std::sync::mpsc::channel::<()>();
    let (release_second, second_gate) = std::sync::mpsc::channel::<()>();
    let actor = |name: &str| AktorNew {
        name: name.into(),
        kind: AktorKind::TokioThread,
        start: AktorStart::Ready(async || ()),
        end: (),
    };

    let runner = support::test_runner(&app);
    let first = aktor_start(&runner, actor("first")).await.er_test()?;
    let second = aktor_start(&runner, actor("second")).await.er_test()?;

    let (began, mut running) = tokio::sync::mpsc::unbounded_channel();
    let block = |held: std::sync::mpsc::Receiver<()>| {
        let began = began.clone();
        async move {
            let _ = began.send(());
            let _ = held.recv();
        }
    };
    let first = first.spawn(block(first_gate), AktorAtStop::MustFinish);
    let second = second.spawn(block(second_gate), AktorAtStop::MustFinish);

    for _ in 0..2 {
        running.recv().await.er_test()?;
    }

    let (error, report) = app.close_now().await.unwrap_err();
    drop((release_first, release_second, first, second));

    assert_eq!(error.still_running, ["first", "second"], "{report}");
    Ok(())
}

#[cfg(feature = "macros")]
#[tokio::test]
async fn admitted_reply_survives_close() -> ErTest {
    #[aktor]
    async fn read(state: &u32) -> Result<(), u32> {
        Err(*state)
    }

    let parent = support::test_app(Duration::from_secs(1));
    let actor = AktorNew {
        name: "reader".into(),
        kind: AktorKind::TokioThread,
        start: AktorStart::Ready(async || 7u32),
        end: (),
    };

    let runner = aktor_start(support::test_runner(&parent), actor)
        .await
        .er_test()?;

    let reply = read(&runner).push();
    runner.close_now().await.er_test()?;
    assert_eq!(reply.await, Ok(Err(7)));
    parent.close_now().await.er_test()?;
    Ok(())
}

#[tokio::test]
async fn stop_before_first_poll() -> ErTest {
    let app = support::test_app(Duration::from_secs(1));
    let (run, ran) = tokio::sync::oneshot::channel();
    let sibling = AktorNew {
        name: "sibling".into(),
        kind: AktorKind::TokioTask {
            runtime: tokio::runtime::Handle::current(),
        },
        start: AktorStart::Ready(async || ()),
        end: async move |()| assert!(ran.await.is_err()),
    };

    let runner = support::test_runner(&app);
    aktor_start(&runner, sibling).await.er_test()?;
    aktor_task(
        &runner,
        task_setup(
            "capture",
            AktorTaskKind::Tokio(Handle::current()),
            AktorAtStop::CanBeCut,
        ),
        async move |_| run.send(()).unwrap(),
        |_| {},
    );

    runner.close_now().await.er_test()?;
    app.close_now().await.er_test()?;
    Ok(())
}
