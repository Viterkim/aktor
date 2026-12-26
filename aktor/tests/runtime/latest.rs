use super::*;
use er::*;
use std::{
    panic::AssertUnwindSafe,
    sync::{Arc, Mutex},
};
use tokio::sync::Notify;

struct Rows(u32, std::marker::PhantomPinned);
struct Database {
    started: Arc<Notify>,
    release: Arc<Notify>,
    calls: Arc<Mutex<Vec<u32>>>,
}

#[aktor]
async fn search(db: &mut Database, query: u32) -> Rows {
    db.calls.lock().unwrap().push(query);

    if query == 1 {
        db.started.notify_one();
        db.release.notified().await;
    }

    Rows(query, std::marker::PhantomPinned)
}

#[tokio::test]
async fn current_results() -> ErTest {
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let calls = Arc::new(Mutex::new(Vec::new()));
    let (handle, app) = thread_actor(
        Database {
            started: started.clone(),
            release: release.clone(),
            calls: calls.clone(),
        },
        1,
    )
    .await;
    let (input, mut output): (aktor::AktorLatestOf<search>, _) = search(&handle, 1).latest();
    started.notified().await;

    for query in 2..=1000 {
        input.send(query);
    }

    release.notify_one();

    let Some(rows) = output.next().await else {
        panic!("latest output missing");
    };

    assert_eq!(rows.0, 1000);
    assert_eq!(*calls.lock().unwrap(), [1, 1000]);

    input.send(7);
    drop(input);

    let Some(rows) = output.next().await else {
        panic!("final output missing");
    };

    assert_eq!(rows.0, 7);
    assert!(output.next().await.is_none());

    app.close_now().await.er_test()?;

    Ok(())
}

#[aktor]
async fn latest_value(state: &usize, input: usize) -> usize {
    *state + input
}

#[tokio::test]
async fn idle_results_end() -> ErTest {
    let (actor, app) = thread_actor(0usize, 1).await;
    let (_input, mut output) = latest_value::latest(&actor);
    let waiting = tokio::spawn(async move { output.next().await });
    tokio::task::yield_now().await;

    app.close_now().await.er_test()?;
    let last = soon("nobody told the idle reader about the close", waiting).await?;
    assert_eq!(last, None);

    Ok(())
}

#[cfg(feature = "local")]
#[tokio::test]
async fn local_idle_results_end() -> ErTest {
    let executor = tokio::task::LocalSet::new();
    executor
        .run_until(async {
            let actor = AktorNew {
                name: "idle".into(),
                kind: AktorKind::TokioLocal {
                    stuck: AktorStuck::Cancel,
                    executor: &executor,
                },
                start: AktorStart::Ready(async || 0usize),
                end: (),
            };
            let app = aktor_main(main_setup(Duration::from_secs(1), async |app| {
                app.start(actor, ()).await
            }))
            .await
            .er_test()?;

            let (_input, mut output) = latest_value::latest(&*app);
            let waiting = tokio::task::spawn_local(async move { output.next().await });
            tokio::task::yield_now().await;

            app.close_now().await.er_test()?;
            let last = soon("nobody told the idle reader about the close", waiting).await?;
            assert_eq!(last, None);

            Ok(())
        })
        .await
}

#[tokio::test]
async fn replacement_drop() -> ErTest {
    use aktor::latest::{SendLatest, Session};

    struct Output(usize);
    impl Drop for Output {
        fn drop(&mut self) {
            if self.0 == 1 {
                panic!("unread output dropped");
            }
        }
    }

    let (handle, app) = thread_actor(0usize, 1).await;
    let (input, mut output) = (&handle).session(
        aktor::AktorOperation {
            name: "replacement",
            caller: std::panic::Location::caller(),
        },
        async |_: &mut usize, input: usize| Output(input),
    );

    input.send(1);
    latest_value(&handle, 0).await;
    assert!(std::panic::catch_unwind(AssertUnwindSafe(|| input.send(2))).is_err());
    assert_eq!(output.next().await.er_test()?.0, 2);

    app.close_now().await.er_test()?;

    Ok(())
}

#[aktor]
async fn reading(value: &u32) -> Result<u32, &'static str> {
    Ok(*value)
}

#[tokio::test]
async fn sibling_latest() -> ErTest {
    let app = support::runner_app().await;
    let source = support::thread_actor(42_u32, 1);
    let subscriber = AktorNew {
        name: "subscriber".into(),
        kind: AktorKind::TokioThread {
            stuck: AktorStuck::Leave,
        },
        start: AktorStart::Opened(async |source: Aktor<u32>| {
            let (_updates, mut results) = reading(&source).latest();
            let value = results.next().await.unwrap().unwrap();
            AktorOpened {
                state: value,
                opened: source,
            }
        }),
        end: (),
    };

    let runner = aktor_runner(
        &app,
        runner_setup(Duration::from_secs(1), async |runner| {
            let source = runner.start(source, ()).await;
            runner.start(subscriber, &source).await
        }),
    )
    .await
    .er_test()?;

    let (_, leaked) = &*runner;
    runner.close_now().await.er_test()?;

    let error = tokio::time::timeout(
        Duration::from_secs(1),
        AssertUnwindSafe(reading(leaked).into_future()).catch_unwind(),
    )
    .await?
    .unwrap_err();
    let message = error.downcast::<String>().unwrap();
    assert!(
        message.contains("Sibling handles only live as long as their runner"),
        "{message}"
    );

    app.close_now().await.er_test()?;
    Ok(())
}

#[tokio::test]
async fn sibling_call_from_cut_job() -> ErTest {
    let app = support::runner_app().await;
    let (enter, entered) = tokio::sync::oneshot::channel();
    let (release, released) = std::sync::mpsc::channel();
    let (observed, polled) = tokio::sync::oneshot::channel();
    let (finished, dropped) = tokio::sync::oneshot::channel();
    let source = support::thread_actor(42_u32, 1);
    let subscriber = AktorNew {
        name: "subscriber".into(),
        kind: AktorKind::TokioThread {
            stuck: AktorStuck::Leave,
        },
        start: AktorStart::Ready(async move |source: Aktor<u32>| {
            aktor_spawn_local(
                async move {
                    enter.send(()).unwrap();
                    released.recv().unwrap();

                    let mut call = core::pin::pin!(reading(&source).into_future());
                    let mut observed = Some(observed);
                    core::future::poll_fn(|cx| {
                        let result = call.as_mut().poll(cx);
                        if let Some(observed) = observed.take() {
                            observed.send(result.is_pending()).unwrap();
                        }
                        result.map(|_| ())
                    })
                    .await;
                    finished.send(()).unwrap();
                },
                AktorAtStop::MustFinish,
            );
        }),
        end: (),
    };

    let runner = aktor_runner(
        &app,
        runner_setup(Duration::from_millis(100), async |runner| {
            let source = runner.start(source, ()).await;
            runner.start(subscriber, &source).await
        }),
    )
    .await
    .er_test()?;

    tokio::time::timeout(Duration::from_secs(2), entered).await??;
    drop(runner.close_now().await);

    release.send(()).unwrap();
    assert!(tokio::time::timeout(Duration::from_secs(2), polled).await??);
    tokio::time::timeout(Duration::from_secs(2), dropped)
        .await?
        .unwrap_err();

    app.close_now().await.er_test()?;
    Ok(())
}

#[tokio::test]
async fn runner_latest_ends() -> ErTest {
    let app = support::runner_app().await;
    let runner = aktor_runner(
        &app,
        runner_setup(Duration::from_secs(1), async |runner| {
            runner.start(support::thread_actor(42_u32, 1), ()).await
        }),
    )
    .await
    .er_test()?;

    let (updates, mut results) = reading::latest(&runner);
    updates.send();
    assert_eq!(results.next().await, Some(Ok(Ok(42))));

    let handle = (*runner).clone();
    runner.close_now().await.er_test()?;
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(1), results.next()).await?,
        Some(Err(AktorRunnerEnded)),
    );
    assert_eq!(results.next().await, None);

    let (late, mut refused) = reading::latest(&handle);
    late.send();
    drop(late);
    assert_eq!(refused.next().await, Some(Err(AktorRunnerEnded)));

    app.close_now().await.er_test()?;
    Ok(())
}

struct BlockedSource {
    entered: Option<tokio::sync::oneshot::Sender<()>>,
    release: std::sync::mpsc::Receiver<()>,
}

#[aktor]
async fn block(source: &mut BlockedSource) {
    source.entered.take().unwrap().send(()).unwrap();
    source.release.recv().unwrap();
}

#[aktor]
async fn value(_: &BlockedSource) -> u32 {
    42
}

#[tokio::test]
async fn abandoned_member_settles() -> ErTest {
    let app = support::runner_app().await;
    let (enter, entered) = tokio::sync::oneshot::channel();
    let (release, release_call) = std::sync::mpsc::channel();
    let (release_end, ending) = std::sync::mpsc::channel();
    let source = AktorNew {
        name: "source".into(),
        kind: AktorKind::TokioThread {
            stuck: AktorStuck::Leave,
        },
        start: AktorStart::Ready(async move || BlockedSource {
            entered: Some(enter),
            release: release_call,
        }),
        end: (),
    }
    .capacity(1);
    let subscriber = AktorNew {
        name: "subscriber".into(),
        kind: AktorKind::TokioThread {
            stuck: AktorStuck::Leave,
        },
        start: AktorStart::Opened(async |source: Aktor<BlockedSource>| AktorOpened {
            state: (),
            opened: source,
        }),
        end: move |()| ending.recv().unwrap(),
    };

    let runner = aktor_runner(
        &app,
        runner_setup(Duration::from_millis(75), async |runner| {
            let source = runner.start(source, ()).await;
            let (_, sibling) = runner.start(subscriber, &source).await;

            (source, sibling)
        }),
    )
    .await
    .er_test()?;

    let (source, sibling) = &*runner;
    let active = block(source).push();
    tokio::time::timeout(Duration::from_secs(1), entered).await??;
    let mut queued = core::pin::pin!(value(source).into_future());
    assert!(queued.as_mut().now_or_never().is_none());
    let (update, mut abandoned) = value::latest(source);
    update.send();
    drop(update);

    let queued_job = sibling.spawn(core::future::ready(()), AktorAtStop::CanBeCut);
    let mut waiting = core::pin::pin!(value(source).into_future());
    assert!(waiting.as_mut().now_or_never().is_none());

    let (_sender, mut results) = value::latest(sibling);
    let mut result = core::pin::pin!(AssertUnwindSafe(results.next()).catch_unwind());
    assert!(result.as_mut().now_or_never().is_none());

    runner.close_now();
    let outcomes = tokio::time::timeout(Duration::from_secs(2), async {
        tokio::join!(active, queued, waiting, result)
    })
    .await?;
    assert_eq!(
        (outcomes.0, outcomes.1, outcomes.2),
        (
            Err(AktorRunnerEnded),
            Err(AktorRunnerEnded),
            Err(AktorRunnerEnded),
        )
    );
    assert!(outcomes.3.is_err());
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(1), abandoned.next()).await?,
        Some(Err(AktorRunnerEnded)),
    );

    let error = tokio::time::timeout(Duration::from_secs(1), queued_job)
        .await?
        .unwrap_err();
    assert_eq!(error.0, AktorJobError::Stopped);

    release.send(()).unwrap();
    release_end.send(()).unwrap();

    app.close_now().await.er_test()?;
    Ok(())
}

#[derive(Default)]
struct Disk {
    writing: Arc<Notify>,
    on_disk: Arc<Mutex<u32>>,
}

const FAILS: u32 = 1;
const HANGS: u32 = 2;
const CRASHES: u32 = 3;

#[aktor]
async fn save(disk: &mut Disk, state: u32) -> Result<(), &'static str> {
    disk.writing.notify_one();
    match state {
        FAILS => {
            tokio::time::sleep(Duration::from_millis(50)).await;
            return Err("full");
        }
        HANGS => std::future::pending().await,
        CRASHES => panic!("disk crashed"),
        _ => {}
    }

    *disk.on_disk.lock().unwrap() = state;
    Ok(())
}

async fn save_at_close(first: u32) -> (u32, Result<(), String>) {
    let (writing, on_disk) = (Arc::new(Notify::new()), Arc::new(Mutex::new(0)));
    let state = Disk {
        writing: writing.clone(),
        on_disk: on_disk.clone(),
    };
    let disk = support::thread_actor(state, 1);
    let lobby = AktorNew {
        name: "lobby".into(),
        kind: AktorKind::TokioThread {
            stuck: AktorStuck::Cancel,
        },
        start: AktorStart::Ready(async move |disk: Aktor<Disk>| {
            let (newest, _) = save::latest(&disk);
            newest.send(first);
            newest
        }),
        end: |newest: AktorLatestOf<save>| newest.send(85),
    };

    let start = async |app: &AktorMainStarting| {
        let disk = app.start(disk, ()).await;
        app.start(lobby, &disk).await;
    };
    let app = aktor_main(main_setup(Duration::from_millis(500), start)).await;

    writing.notified().await;
    let closed = match app {
        Ok(app) => app.close_now().await.er_report(),
        Err((_, report)) => Err(report),
    };
    let on_disk = *on_disk.lock().unwrap();
    (on_disk, closed)
}

#[tokio::test]
async fn newest_after_a_failed_one() {
    assert_eq!(save_at_close(FAILS).await.0, 85);
}

#[tokio::test]
async fn lost_newest_is_in_the_report() {
    for first in [HANGS, CRASHES] {
        let report = save_at_close(first).await.1.unwrap_err();
        assert!(report.contains("LastInputLost"), "{report}");
    }
}

#[aktor]
fn blocks(_: &mut Disk) {
    std::thread::sleep(Duration::from_millis(500));
}

#[tokio::test]
async fn lost_pushes_are_in_the_report() -> ErTest {
    for grace in [Duration::from_millis(50), Duration::from_secs(5)] {
        let disk = support::thread_actor(Disk::default(), 1);
        let setup = main_setup(grace, async |app| app.start(disk, ()).await);
        let app = aktor_main(setup).await.er_test()?;

        drop(blocks(&app).push());
        drop(save(&app, CRASHES).push());
        drop(save(&app, 85).push());
        let report = app.close_now().await.unwrap_err().1;

        assert!(report.contains("PushesNeverRan"), "{report}");
    }
    Ok(())
}

#[cfg(feature = "local")]
#[tokio::test]
async fn local_lost_newest() -> ErTest {
    let executor = tokio::task::LocalSet::new();
    let writing = Arc::new(Notify::new());
    let state = Disk {
        writing: writing.clone(),
        on_disk: Arc::default(),
    };

    let disk = AktorNew {
        name: "disk".into(),
        kind: AktorKind::TokioLocal {
            stuck: AktorStuck::Cancel,
            executor: &executor,
        },
        start: AktorStart::Ready(async || state),
        end: (),
    };
    let setup = main_setup(Duration::from_millis(100), async |app| {
        app.start(disk, ()).await
    });
    let app = executor.run_until(aktor_main(setup)).await.er_test()?;

    let (newest, _) = save::latest(&*app);
    newest.send(HANGS);
    executor.run_until(writing.notified()).await;
    newest.send(85);
    let report = executor.run_until(app.close_now()).await.unwrap_err().1;

    assert!(report.contains("LastInputLost"), "{report}");
    Ok(())
}
