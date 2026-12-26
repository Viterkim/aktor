use super::*;
use aktor::Aktor;
use core::{convert::Infallible, future::poll_fn, task::Poll};
use er::*;
use futures_util::task::AtomicWaker;
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
use tokio::sync::Notify;

fn start<S: 'static>(
    actor: impl AktorDefinition<Aktor<S>>,
) -> impl Future<Output = Result<AktorMain<Aktor<S>>, (AktorStartError<Infallible>, String)>> {
    aktor_main(main_setup(Duration::from_secs(5), async |app| {
        app.start(actor, ()).await
    }))
}

#[tokio::test]
async fn drop_job_ends_at_the_stop() -> ErTest {
    for _ in 0..50 {
        let app = start(crate::support::thread_actor((), 1)).await.er_test()?;
        let job = app.spawn(
            async { aktor_stopping().stopped().await },
            AktorAtStop::CanBeCut,
        );
        // Once this one is done, the first one is waiting for the stop.
        app.spawn(async {}, AktorAtStop::CanBeCut).await.er_test()?;

        app.close_now().await.er_test()?;
        assert!(job.await.is_err());
    }
    Ok(())
}

#[aktor]
fn save_later(saved: &mut Arc<AtomicUsize>) {
    let saved = saved.clone();
    let save = async move {
        tokio::task::yield_now().await;
        saved.fetch_add(1, Ordering::Relaxed);
    };
    aktor_spawn(save, AktorAtStop::MustFinish);
}

#[tokio::test]
async fn saves_start_until_end_is_through() -> ErTest {
    let saved = Arc::new(AtomicUsize::new(0));
    let state = saved.clone();
    let actor = AktorNew {
        name: "files".into(),
        kind: AktorKind::TokioThread {
            stuck: AktorStuck::Cancel,
        },
        start: AktorStart::Ready(async || state),
        end: async |mut state| save_later(&mut state).await,
    };
    let app = start(actor).await.er_test()?;

    for _ in 0..3 {
        drop(save_later(&app).push());
    }
    app.close_now().await.er_test()?;

    assert_eq!(saved.load(Ordering::Relaxed), 4);
    Ok(())
}

#[derive(Default)]
struct Wake {
    pending: AtomicBool,
    waker: AtomicWaker,
    registered: Notify,
    ran: Notify,
    inline: AtomicBool,
}

#[aktor]
async fn serve(wake: &mut Arc<Wake>) {
    let wake = wake.clone();

    aktor_spawn(
        async move {
            poll_fn(|cx| {
                wake.waker.register(cx.waker());

                match wake.pending.swap(false, Ordering::AcqRel) {
                    true => Poll::Ready(()),
                    false => {
                        wake.registered.notify_one();
                        Poll::Pending
                    }
                }
            })
            .await;

            // An audio callback relies on this, a spawned Tokio task would put a lock on its wake.
            wake.inline
                .store(tokio::task::try_id().is_none(), Ordering::SeqCst);
            wake.ran.notify_one();
        },
        aktor::AktorAtStop::MustFinish,
    );
}

#[tokio::test]
async fn woken_from_outside() -> ErTest {
    let wake = Arc::new(Wake::default());
    let state = wake.clone();
    let started = start(AktorNew {
        name: "speaker".into(),
        kind: AktorKind::TokioThread {
            stuck: AktorStuck::Cancel,
        },
        start: aktor::AktorStart::Ready(async move || state),
        end: (),
    })
    .await
    .er_test()?;

    serve(&started).await;
    tokio::time::timeout(Duration::from_secs(5), wake.registered.notified()).await?;

    let outside = wake.clone();

    std::thread::spawn(move || {
        outside.pending.store(true, Ordering::Release);
        outside.waker.wake();
    })
    .join()
    .unwrap();

    tokio::time::timeout(Duration::from_secs(5), wake.ran.notified()).await?;
    assert!(wake.inline.load(Ordering::SeqCst));

    started.close_now().await.er_test()?;

    Ok(())
}

#[tokio::test]
async fn close_waits_for_spawned() -> ErTest {
    let (local, mut local_done) = tokio::sync::oneshot::channel();
    let (external, mut external_done) = tokio::sync::oneshot::channel();
    let (ended, end_saw) = tokio::sync::oneshot::channel();

    let started = start(AktorNew {
        name: "video".into(),
        kind: AktorKind::TokioThread {
            stuck: AktorStuck::Leave,
        },
        start: aktor::AktorStart::Ready(async move || {
            aktor_spawn_local(
                async move {
                    aktor_stopping().stopped().await;
                    local.send(()).unwrap();
                },
                AktorAtStop::MustFinish,
            );
        }),
        end: move |()| {
            ended
                .send((local_done.try_recv(), external_done.try_recv()))
                .unwrap();
        },
    })
    .await
    .er_test()?;

    started.spawn(
        async move {
            aktor_stopping().stopped().await;
            external.send(()).unwrap();
        },
        AktorAtStop::MustFinish,
    );

    started.close_now().await.er_test()?;
    assert_eq!(end_saw.await?, (Ok(()), Ok(())));

    Ok(())
}

#[tokio::test]
async fn quit_passes_receipts() -> ErTest {
    let started = start(support::thread_actor((), 1)).await.er_test()?;

    let dropped = started.spawn(core::future::pending::<()>(), AktorAtStop::CanBeCut);
    let first = started.spawn(dropped, AktorAtStop::MustFinish);
    drop(started.spawn(first, AktorAtStop::MustFinish));

    started.close_now().await.er_test()?;
    Ok(())
}

#[aktor]
async fn save_draft(db: &mut rusqlite::Connection) {
    db.execute("INSERT INTO drafts VALUES ('last edit')", [])
        .unwrap();
}

#[tokio::test]
async fn leave_end() -> ErTest {
    let (checkpoint, saved) = tokio::sync::oneshot::channel();

    let database = AktorNew {
        name: "database".into(),
        kind: AktorKind::TokioThread {
            stuck: AktorStuck::Cancel,
        },
        start: AktorStart::Ready(async || {
            let db = rusqlite::Connection::open_in_memory().unwrap();
            db.execute("CREATE TABLE drafts (value TEXT)", []).unwrap();
            db
        }),
        end: move |db: rusqlite::Connection| {
            let value: String = db
                .query_row("SELECT value FROM drafts", [], |row| row.get(0))
                .unwrap();
            checkpoint.send(value).unwrap()
        },
    };
    let writer = AktorNew {
        name: "writer".into(),
        kind: AktorKind::TokioThread {
            stuck: AktorStuck::Leave,
        },
        start: AktorStart::Ready(async |db: Aktor<rusqlite::Connection>| db),
        end: async |db: Aktor<rusqlite::Connection>| save_draft(&db).await,
    };

    let app = aktor_main(main_setup(Duration::from_secs(5), async |app| {
        let database = app.start(database, ()).await;
        app.start(writer, &database).await;
    }))
    .await
    .er_test()?;

    app.close_now().await.er_test()?;
    assert_eq!(saved.await.er_test()?, "last edit");

    Ok(())
}

struct BrokenJob(bool);
impl Future for BrokenJob {
    type Output = ();

    fn poll(self: core::pin::Pin<&mut Self>, _: &mut core::task::Context<'_>) -> Poll<()> {
        if self.0 {
            panic!("job failed")
        }
        Poll::Pending
    }
}
impl Drop for BrokenJob {
    fn drop(&mut self) {
        panic!("job failed")
    }
}

#[tokio::test]
async fn independent_job_panics() -> ErTest {
    // std prints a whole backtrace for a panic inside a panic, and every other panic in the process waits for it.
    if std::env::var_os("AKTOR_TEST_CASE").is_none() {
        let output = support::run_test("spawned::independent_job_panics", "own process");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(output.status.success(), "{stderr}");

        return Ok(());
    }

    let group = start(AktorNew {
        name: "jobs".into(),
        kind: AktorKind::TokioThread {
            stuck: AktorStuck::Cancel,
        },
        start: aktor::AktorStart::Ready(async move || {
            aktor_spawn(BrokenJob(false), aktor::AktorAtStop::CanBeCut);
            aktor_spawn(BrokenJob(true), aktor::AktorAtStop::MustFinish);
        }),
        end: (),
    });

    let report = match group.await {
        Ok(app) => {
            soon("the panics never closed the app", app.closed())
                .await
                .unwrap_err()
                .1
        }
        Err((_, text)) => text,
    };
    assert_eq!(report.matches("job failed").count(), 3, "{report}");

    Ok(())
}

#[tokio::test]
async fn failed_job_nobody_took() {
    let (actor, app) = thread_actor((), 1).await;
    drop(actor.spawn(
        async { Err::<(), _>(((), String::from("write failed"))) },
        AktorAtStop::MustFinish,
    ));

    let closed = soon("the failed job never closed the app", app.closed()).await;
    let text = closed.unwrap_err().1;
    assert_eq!(text.matches("write failed").count(), 1, "{text}");
}

#[tokio::test]
async fn aborted_job() -> ErTest {
    let (actor, _group) = thread_actor((), 1).await;
    let job = actor.spawn(core::future::pending::<()>(), AktorAtStop::MustFinish);

    job.abort();
    let result = soon("the job outlived its abort", job).await;
    er_assert_err!(result, AktorJobError::Stopped);

    Ok(())
}

#[tokio::test]
async fn jobs_at_grace() -> ErTest {
    let grace = Duration::from_secs(1);

    for stuck in [AktorStuck::Cancel, AktorStuck::Leave] {
        let (saved, database_end) = tokio::sync::oneshot::channel();
        let database = AktorNew {
            name: "database".into(),
            kind: AktorKind::TokioThread {
                stuck: AktorStuck::Cancel,
            },
            start: AktorStart::Ready(async || ()),
            end: move |()| saved.send(()).unwrap(),
        };
        let files = AktorNew {
            name: "files".into(),
            kind: AktorKind::TokioTask {
                stuck,
                runtime: tokio::runtime::Handle::current(),
            },
            start: AktorStart::Ready(async || ()),
            end: (),
        };

        let group = aktor_main(main_setup(grace, async |app| {
            app.start(database, ()).await;
            app.start(files, ()).await
        }))
        .await
        .er_test()?;
        let (entered, running) = tokio::sync::oneshot::channel();
        let job = group.spawn(
            async move {
                entered.send(()).unwrap();
                aktor_stopping().stopped().await;
                tokio::time::sleep(grace * 2).await;
            },
            AktorAtStop::MustFinish,
        );
        tokio::time::timeout(Duration::from_secs(5), running).await??;

        let closed = group.close_now().await;
        let job = tokio::time::timeout(Duration::from_secs(5), job).await?;
        let saved = tokio::time::timeout(Duration::from_secs(5), database_end).await?;
        assert_eq!(
            (job.is_err(), saved.is_ok()),
            (stuck == AktorStuck::Cancel, true),
            "{closed:?}"
        );
    }

    Ok(())
}

#[tokio::test]
async fn blocking_loop_wake() -> ErTest {
    let (entered, waiting) = tokio::sync::oneshot::channel();
    let (done, late_ran) = tokio::sync::oneshot::channel();
    let parent = crate::support::runner_app().await;
    let group = empty_runner(&parent, Duration::from_secs(5));
    let device = aktor_thread_async(
        &group,
        thread("device", AktorAtStop::CanBeCut),
        async move |stopping| {
            let (wake, wait) = std::sync::mpsc::channel();
            let _guard = stopping.on_stop(move || {
                wake.send(()).unwrap();
                panic!("device wake");
            });
            entered.send(()).unwrap();
            wait.recv_timeout(Duration::from_secs(5)).unwrap();

            let (late, ran) = std::sync::mpsc::channel();
            let _late = stopping.on_stop(move || late.send(()).unwrap());
            done.send(ran.try_recv()).unwrap();
        },
        |_| {},
    );
    waiting.await.er_test()?;
    let text = group.close_now().await.unwrap_err().1;
    let late = tokio::time::timeout(Duration::from_secs(5), late_ran).await??;
    assert_eq!(late, Ok(()));
    assert_eq!(text.matches("device wake").count(), 1, "{text}");

    drop(device);
    parent.close_now().await.er_test()?;
    Ok(())
}

#[tokio::test]
async fn blocked_job_cut() -> ErTest {
    let (release, waiting) = std::sync::mpsc::channel::<()>();
    let (entered, running) = tokio::sync::oneshot::channel();
    let started = aktor_main(main_setup(Duration::from_millis(40), async |app| {
        app.start(support::thread_actor((), 1), ()).await
    }))
    .await
    .er_test()?;
    let receipt = (*started).spawn(
        async move {
            entered.send(()).unwrap();
            waiting.recv().unwrap();
        },
        AktorAtStop::MustFinish,
    );
    running.await.er_test()?;

    let stopping = started.close_now();

    let cut = soon("the receipt never heard of the cut", receipt).await;
    let Err((AktorJobError::Crashed, report)) = cut else {
        panic!("blocked job missed its cut")
    };
    release.send(()).er_test()?;
    assert!(report.contains("spawned.rs"), "{report}");
    assert!(stopping.await.is_err());

    Ok(())
}

#[aktor]
async fn wait_for_refresh(_: &mut (), ready: tokio::sync::oneshot::Sender<()>) {
    let (refresh, dropped) = tokio::sync::oneshot::channel::<()>();
    aktor_spawn(
        async move {
            core::future::pending::<()>().await;
            refresh.send(()).unwrap();
        },
        AktorAtStop::CanBeCut,
    );
    ready.send(()).unwrap();
    assert!(dropped.await.is_err());
}

#[tokio::test]
async fn drop_job_during_call() -> ErTest {
    let (actor, group) = thread_actor((), 1).await;
    let (ready, running) = tokio::sync::oneshot::channel();

    let reply = wait_for_refresh(&actor, ready).push();
    running.await.er_test()?;
    let stop = group.close_now();
    soon("the stop never dropped the job", reply).await;
    stop.await.er_test()?;

    Ok(())
}

#[cfg(feature = "local")]
async fn broken_upload() {
    panic!("upload failed");
}

#[cfg(feature = "local")]
#[aktor]
async fn upload(_: &mut Arc<AtomicBool>, queued: tokio::sync::oneshot::Receiver<()>) {
    aktor_spawn(
        async {
            queued.await.unwrap();
            broken_upload().await;
        },
        AktorAtStop::CanBeCut,
    );
    aktor_stopping().stopped().await;
}

#[cfg(feature = "local")]
#[aktor]
async fn save(saved: &mut Arc<AtomicBool>) {
    saved.store(true, Ordering::Relaxed);
}

#[cfg(feature = "local")]
#[tokio::test]
async fn job_panics() -> ErTest {
    macro_rules! check {
        ($setup:ident($($clock:expr)?), $kind:expr) => {{
            let grace = Duration::from_secs(5);
            let written = Arc::new(AtomicBool::new(false));
            let write = written.clone();
            let starting = AktorNew {
                name: "starting".into(),
                kind: $kind,
                start: AktorStart::Ready(async move || {
                    aktor_spawn(
                        async move {
                            tokio::time::sleep(Duration::from_millis(20)).await;
                            write.store(true, Ordering::Relaxed);
                        },
                        AktorAtStop::MustFinish,
                    );
                    aktor_spawn(broken_upload(), AktorAtStop::CanBeCut);
                    core::future::pending::<()>().await
                }),
                end: (),
            };
            let started = aktor_main($setup($($clock,)? grace, async |app| {
                app.start(starting, ()).await
            }))
            .await;
            let text = started.err().map(|(_, text)| text).unwrap_or_default();
            assert_eq!(text.matches("upload failed").count(), 1, "{text}");
            assert!(written.load(Ordering::Relaxed), "{text}");

            let saved = Arc::new(AtomicBool::new(false));
            let state = saved.clone();
            let actor = AktorNew {
                name: "storage".into(),
                kind: $kind,
                start: AktorStart::Ready(async move || state),
                end: (),
            };
            let app = aktor_main($setup($($clock,)? grace, async |app| {
                app.start(actor, ()).await
            }))
            .await
            .er_test()?;

            let (go, queued) = tokio::sync::oneshot::channel();
            let _upload = upload(&app, queued).push();
            let _save = save(&app).push();
            go.send(()).unwrap();

            let report = app.closed().await.unwrap_err().1;
            assert_eq!(report.matches("upload failed").count(), 1, "{report}");
            assert!(saved.load(Ordering::Relaxed), "{report}");
        }};
    }

    let executor = tokio::task::LocalSet::new();
    let stuck = AktorStuck::Cancel;
    let checks = executor.run_until(async {
        check!(main_setup(), AktorKind::TokioThread { stuck });
        check!(
            main_setup(),
            AktorKind::TokioTask {
                stuck,
                runtime: tokio::runtime::Handle::current()
            }
        );
        check!(
            main_setup(),
            AktorKind::TokioLocal {
                stuck,
                executor: &executor
            }
        );
        check!(local_setup(local::clock::Tokio), AktorKind::Local { stuck });

        ErTest::Ok(())
    });
    tokio::time::timeout(Duration::from_secs(10), checks).await?
}
