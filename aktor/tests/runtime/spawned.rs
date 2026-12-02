use super::*;
use aktor::Aktor;
use core::{future::poll_fn, task::Poll};
use er::*;
use futures_util::task::AtomicWaker;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

fn start<Path, Actors: AktorActors<Path, Group = AktorGroup>>(
    actors: Actors,
) -> AktorStarting<Actors> {
    aktor_start(AktorSetup {
        actors,
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(5),
            stuck: aktor::AktorGroupStuck::KeepRunning,
        },
    })
}

#[derive(Default)]
struct Wake {
    pending: AtomicBool,
    waker: AtomicWaker,
    ran: AtomicBool,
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
                    false => Poll::Pending,
                }
            })
            .await;

            // An audio callback relies on this, a spawned Tokio task would put a lock on its wake.
            wake.inline
                .store(tokio::task::try_id().is_none(), Ordering::SeqCst);
            wake.ran.store(true, Ordering::SeqCst);
        },
        aktor::AktorJob::FinishBeforeEnd,
    );
}

// Work spawned on the owner runs inline next to its calls, woken from a thread outside Tokio.
#[tokio::test]
async fn woken_from_outside() -> ErTest {
    let wake = Arc::new(Wake::default());
    let state = wake.clone();
    let started = aktor_start(AktorSetup {
        actors: AktorNew {
            name: "speaker".into(),
            kind: AktorKind::TokioThread(AktorStuck::Kill),
            start: aktor::AktorStart::Ready(async move || state),
            end: (),
            hooks: AktorHooks::NONE,
            capacity: 4,
        },
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(5),
            stuck: aktor::AktorGroupStuck::KeepRunning,
        },
    });

    let (started, _) = started.await.er_test()?;

    serve(&started).await;

    let outside = wake.clone();

    std::thread::spawn(move || {
        outside.pending.store(true, Ordering::Release);
        outside.waker.wake();
    })
    .join()
    .unwrap();

    while !wake.ran.load(Ordering::SeqCst) {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }

    assert!(wake.inline.load(Ordering::SeqCst));

    started.close_now();
    assert!(!started.wait_until_closed().await.failed());

    Ok(())
}

struct ThreadSelfRef {
    own: Option<AktorStarted<Aktor<ThreadSelfRef>>>,
}

#[aktor]
async fn thread_store_self(state: &mut ThreadSelfRef, handle: AktorStarted<Aktor<ThreadSelfRef>>) {
    state.own = Some(handle);
}

#[aktor]
async fn thread_self_retain(_state: &mut ThreadSelfRef) {}

#[aktor]
async fn thread_spawn_self_caller(
    _state: &mut ThreadSelfRef,
    handle: AktorStarted<Aktor<ThreadSelfRef>>,
) {
    aktor_spawn(
        async move {
            aktor_stopping().stopped().await;
            assert!(
                thread_self_retain(&handle)
                    .into_future()
                    .now_or_never()
                    .is_none()
            );
        },
        aktor::AktorJob::FinishBeforeEnd,
    );
}

#[tokio::test]
async fn end_self_call_is_refused() -> ErTest {
    let started = aktor_start(AktorSetup {
        actors: AktorNew {
            name: "thread self call".into(),
            kind: AktorKind::TokioThread(AktorStuck::Kill),
            start: aktor::AktorStart::Ready(async || ThreadSelfRef { own: None }),
            end: async |state: ThreadSelfRef| {
                let handle = state.own.unwrap();
                assert!(
                    thread_self_retain(&handle)
                        .into_future()
                        .now_or_never()
                        .is_none()
                );
            },
            hooks: AktorHooks::NONE,
            capacity: 4,
        },
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(10),
            stuck: aktor::AktorGroupStuck::KeepRunning,
        },
    });
    let (started, _) = started.await.er_test()?;

    thread_store_self(&started, started.clone()).await;

    started.close_now();
    let report = tokio::time::timeout(Duration::from_secs(2), started.wait_until_closed())
        .await
        .expect("self call kept end waiting");

    assert!(!report.failed(), "{report}");

    Ok(())
}

#[tokio::test]
async fn joined_self_call_is_refused() -> ErTest {
    let started = aktor_start(AktorSetup {
        actors: AktorNew {
            name: "bodies".into(),
            kind: AktorKind::TokioThread(AktorStuck::Kill),
            start: aktor::AktorStart::Ready(async || ThreadSelfRef { own: None }),
            end: (),
            hooks: AktorHooks::NONE,
            capacity: 4,
        },
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: Duration::from_millis(80),
            stuck: aktor::AktorGroupStuck::KeepRunning,
        },
    });
    let (started, _) = started.await.er_test()?;

    thread_spawn_self_caller(&started, started.clone()).await;

    started.close_now();
    let report = started.wait_until_closed().await;
    assert!(!report.failed(), "{report}");

    Ok(())
}

#[tokio::test]
async fn retire_from_spawned() -> ErTest {
    let (fail, failed) = tokio::sync::oneshot::channel::<()>();
    let (done, mut finished) = tokio::sync::oneshot::channel();
    let (ended, end_saw) = tokio::sync::oneshot::channel();

    let _started = start(AktorNew {
        name: "video".into(),
        kind: AktorKind::TokioThread(AktorStuck::Kill),
        start: aktor::AktorStart::Ready(async move || {
            aktor_spawn_local(
                async move {
                    failed.await.unwrap();
                    aktor_retire();
                    tokio::task::yield_now().await;
                    done.send("device lost").unwrap();
                },
                AktorJob::FinishBeforeEnd,
            );
        }),
        end: move |()| {
            ended.send(finished.try_recv()).unwrap();
        },
        hooks: AktorHooks::NONE,
        capacity: 32,
    });

    fail.send(()).er_test()?;

    assert_eq!(end_saw.await.er_test()?.er_test()?, "device lost");

    Ok(())
}

#[aktor]
async fn save_draft(db: &mut rusqlite::Connection) {
    db.execute("INSERT INTO drafts VALUES ('last edit')", [])
        .unwrap();
}

#[aktor]
async fn draft_count(db: &rusqlite::Connection) -> ErResult<i64, DraftErr> {
    db.query_row("SELECT COUNT(*) FROM drafts", [], |row| row.get(0))
        .er(())
}

#[derive(Er)]
struct DraftErr;
async fn start_writer(
    db: Aktor<rusqlite::Connection>,
) -> ErResult<Aktor<rusqlite::Connection>, DraftErr> {
    assert_eq!(draft_count(&db).await?, 0);
    Ok(db)
}

#[tokio::test]
async fn leave_end() -> ErTest {
    for stuck in [AktorGroupStuck::KeepRunning, AktorGroupStuck::AbortProcess] {
        let (checkpoint, saved) = tokio::sync::oneshot::channel();
        let (entered, flushing) = tokio::sync::oneshot::channel();
        let (release, writer) = tokio::sync::oneshot::channel();
        let grace = Duration::from_millis(200);

        let (app, _) = aktor_start(AktorSetup {
            actors: (
                AktorNew {
                    name: "database".into(),
                    kind: AktorKind::TokioThread(AktorStuck::Kill),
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
                    hooks: AktorHooks::NONE,
                    capacity: 1,
                },
                AktorNew {
                    name: "writer".into(),
                    kind: AktorKind::TokioThread(AktorStuck::Leave),
                    start: AktorStart::Try(start_writer),
                    end: async move |db: Aktor<rusqlite::Connection>| {
                        entered.send(()).unwrap();
                        writer.await.unwrap();
                        save_draft(&db).await;
                    },
                    hooks: AktorHooks::NONE,
                    capacity: 1,
                },
            ),
            on_close: |_| {},
            grace: aktor::AktorGrace {
                duration: grace,
                stuck,
            },
        })
        .await
        .er_test()?;
        app.close_now();
        let stop = app.wait_until_closed();
        let report = tokio::time::timeout(Duration::from_secs(2), async {
            flushing.await.unwrap();
            tokio::time::sleep(grace + grace / 4).await;
            release.send(()).unwrap();
            stop.await
        })
        .await?;

        assert_eq!(saved.await.er_test()?, "last edit");
        assert!(
            report
                .to_string()
                .contains("writer exceeded its shutdown grace")
        );
    }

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
    let group = start(AktorNew {
        name: "jobs".into(),
        kind: AktorKind::TokioThread(AktorStuck::Kill),
        start: aktor::AktorStart::Ready(async move || {
            aktor_spawn(BrokenJob(false), aktor::AktorJob::FinishBeforeEnd);
            aktor_spawn(BrokenJob(true), aktor::AktorJob::FinishBeforeEnd);
        }),
        end: (),
        hooks: AktorHooks::NONE,
        capacity: 2,
    });

    let report = match group.await {
        Ok((app, _)) => app.wait_until_closed().await.to_string(),
        Err((_, text)) => text,
    };
    assert!(report.to_string().contains("job"), "{report}");
    assert_eq!(report.to_string().matches("job failed").count(), 3);

    Ok(())
}

#[tokio::test]
async fn drop_stops() -> ErTest {
    let (stopped, saw_stop) = tokio::sync::oneshot::channel();

    let started = start(AktorNew {
        name: "owned".into(),
        kind: AktorKind::TokioThread(AktorStuck::Kill),
        start: aktor::AktorStart::Ready(async move || {
            let mut stopping = aktor_stopping();
            aktor_spawn_local(
                async move {
                    stopping.stopped().await;
                    stopped.send(()).unwrap();
                },
                AktorJob::FinishBeforeEnd,
            );
        }),
        end: (),
        hooks: AktorHooks::NONE,
        capacity: 32,
    });

    let (started, _) = started.await.er_test()?;
    started.close_now();
    assert!(!started.wait_until_closed().await.failed());

    saw_stop.await.er_test()?;

    Ok(())
}

#[tokio::test]
async fn retire_in_start() -> ErTest {
    async fn retired<Path, S: AktorActors<Path, Group = AktorGroup>>(actors: S) -> ErTest {
        let (closed, finished) = tokio::sync::oneshot::channel();
        let opening = aktor_start(AktorSetup {
            actors,
            on_close: move |report| closed.send(report).unwrap(),
            grace: aktor::AktorGrace {
                duration: Duration::from_secs(5),
                stuck: AktorGroupStuck::KeepRunning,
            },
        });
        let (error, _) = er_assert_err!(opening.await);
        assert!(finished.await.is_err());
        assert!(matches!(error, aktor::AktorStartError::Failed));
        Ok(())
    }

    retired(AktorNew {
        name: "thread".into(),
        kind: AktorKind::TokioThread(AktorStuck::Kill),
        start: aktor::AktorStart::Ready(async || {
            aktor_retire();
        }),
        end: (),
        hooks: AktorHooks::NONE,
        capacity: 32,
    })
    .await?;
    retired(AktorNew {
        name: "task".into(),
        kind: AktorKind::TokioTask {
            stuck: AktorStuck::Kill,
            runtime: tokio::runtime::Handle::current(),
        },
        start: aktor::AktorStart::Ready(async || {
            aktor_retire();
        }),
        end: (),
        hooks: AktorHooks::NONE,
        capacity: 32,
    })
    .await?;

    Ok(())
}

#[tokio::test]
async fn external_jobs() -> ErTest {
    let (actor, group) = thread_actor((), 1).await;
    let (entered, running) = tokio::sync::oneshot::channel();
    let (release, waiting) = tokio::sync::oneshot::channel();

    let receipt = actor.spawn(
        async move {
            entered.send(()).unwrap();
            waiting.await.unwrap();
            Ok::<_, ((), String)>(7)
        },
        AktorJob::FinishBeforeEnd,
    );
    running.await.er_test()?;
    actor
        .spawn(async {}, AktorJob::DropAtStop)
        .await
        .er_test()?;

    release.send(()).er_test()?;
    assert_eq!(receipt.await.er_test()?, 7);

    let job = actor.spawn(
        async { Err::<(), _>(((), String::from("write failed"))) },
        AktorJob::FinishBeforeEnd,
    );
    drop(job);
    let report = group.wait_until_closed().await;
    assert_eq!(report.to_string().matches("write failed").count(), 1);

    Ok(())
}

#[tokio::test]
async fn jobs_at_grace() -> ErTest {
    for stuck in [AktorStuck::Kill, AktorStuck::Leave] {
        let (release, waiting) = tokio::sync::oneshot::channel::<()>();
        let (end, mut ended) = tokio::sync::oneshot::channel();
        let group = aktor_start(AktorSetup {
            actors: AktorNew {
                name: "files".into(),
                kind: AktorKind::TokioTask {
                    stuck,
                    runtime: tokio::runtime::Handle::current(),
                },
                start: AktorStart::Ready(async || ()),
                end: async move |()| {
                    end.send(()).unwrap();
                },
                capacity: 1,
                hooks: AktorHooks::NONE,
            },
            on_close: |_| {},
            grace: aktor::AktorGrace {
                duration: Duration::from_millis(40),
                stuck: AktorGroupStuck::KeepRunning,
            },
        });
        let (group, _) = group.await.er_test()?;
        let job = group.spawn(
            async move {
                waiting.await.unwrap();
            },
            AktorJob::FinishBeforeEnd,
        );
        group.close_now();
        let stopping = group.wait_until_closed();

        if stuck == AktorStuck::Kill {
            let Err((AktorJobError::Dropped, _)) = job.await else {
                panic!("job was not cut")
            };
            let report = stopping.await.to_string();
            assert!(report.contains("spawned.rs"), "{report}");
        } else {
            assert!(ended.try_recv().is_err());
            release.send(()).er_test()?;
            job.await.er_test()?;
            ended.await.er_test()?;
            assert!(!stopping.await.failed());
        }
    }

    Ok(())
}

#[tokio::test]
async fn blocking_loop_wake() -> ErTest {
    let (entered, waiting) = tokio::sync::oneshot::channel();
    let parent = crate::support::runner_app().await;
    let group = aktor_run(
        &parent,
        aktor::AktorRunnerSetup {
            actors: aktor::AktorNew {
                name: "device".into(),
                kind: AktorKind::TokioThread(aktor::AktorStuck::Leave),
                start: AktorWork::run(
                    async move |_| {
                        let stopping = aktor_stopping();
                        let (wake, wait) = std::sync::mpsc::channel();
                        let guard = stopping.on_stop(|| panic!("unregistered"));
                        drop(guard);
                        let observed = stopping.clone();
                        let _guard = stopping.on_stop(move || {
                            assert!(observed.is_stopping());
                            wake.send(std::thread::current().id()).unwrap();
                            panic!("device wake");
                        });
                        entered.send(()).unwrap();
                        assert_ne!(
                            wait.recv_timeout(Duration::from_secs(2)).unwrap(),
                            std::thread::current().id()
                        );
                        let (late, ran) = std::sync::mpsc::channel();
                        let _late = stopping
                            .on_stop(move || late.send(std::thread::current().id()).unwrap());
                        assert_eq!(ran.try_recv().unwrap(), std::thread::current().id());
                    },
                    AktorJob::DropAtStop,
                ),
                end: (),
                hooks: AktorHooks::NONE,
                capacity: 1,
            },
            grace: Duration::from_secs(5),
            on_close: |_| {},
        },
    );
    let (group, _) = group.await.er_test()?;
    waiting.await.er_test()?;
    group.close_now();
    let report = group.wait_until_closed().await;
    assert_eq!(report.to_string().matches("device wake").count(), 1);

    parent.close_now();
    parent.wait_until_closed().await.into_result().er_test()?;
    Ok(())
}

#[tokio::test]
async fn blocked_job_cut() -> ErTest {
    let (release, waiting) = std::sync::mpsc::channel::<()>();
    let (entered, running) = tokio::sync::oneshot::channel();
    let started = aktor_start(AktorSetup {
        actors: support::thread_actor((), 1),
        grace: aktor::AktorGrace {
            duration: Duration::from_millis(40),
            stuck: AktorGroupStuck::KeepRunning,
        },
        on_close: |_| {},
    });
    let (started, _) = started.await.er_test()?;
    let receipt = (*started).spawn(
        async move {
            entered.send(()).unwrap();
            waiting.recv().unwrap();
        },
        AktorJob::FinishBeforeEnd,
    );
    running.await.er_test()?;

    started.close_now();
    let stopping = started.wait_until_closed();

    let Err((AktorJobError::Dropped, report)) = receipt.await else {
        panic!("blocked job missed its cut")
    };
    release.send(()).er_test()?;
    assert!(report.contains("spawned.rs"), "{report}");
    assert!(stopping.await.failed());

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
        AktorJob::DropAtStop,
    );
    ready.send(()).unwrap();
    assert!(dropped.await.is_err());
}

#[tokio::test]
async fn drop_job_during_call() -> ErTest {
    let (actor, group) = thread_actor((), 1).await;
    let (ready, running) = tokio::sync::oneshot::channel();

    let reply = wait_for_refresh(&actor, ready).send().await;
    running.await.er_test()?;
    group.close_now();
    let stop = group.wait_until_closed();
    reply.await;
    assert!(!stop.await.failed());

    Ok(())
}
