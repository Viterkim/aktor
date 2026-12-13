use super::*;
use aktor::Aktor;
use core::{future::poll_fn, task::Poll};
use er::*;
use futures_util::task::AtomicWaker;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use tokio::sync::Notify;

fn start<Path, Actors: AktorActors<Path, Group = AktorGroup>>(
    actors: Actors,
) -> AktorStarting<Actors> {
    aktor_start(AktorSetup {
        actors,
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(5),
            process: aktor::AktorProcess::KeepRunning,
        },
    })
}

#[test]
#[should_panic(expected = "aktor_spawn needs a running actor")]
fn spawn_outside_actor() {
    aktor_spawn(async {}, AktorJob::DropAtStop);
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
        aktor::AktorJob::FinishBeforeEnd,
    );
}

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
        },
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(5),
            process: aktor::AktorProcess::KeepRunning,
        },
    });

    let (started, _) = started.await.er_test()?;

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

    assert!(!started.close_now().await.failed());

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
            assert!(thread_self_retain(&handle).send().now_or_never().is_none());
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
                assert!(thread_self_retain(&handle).send().now_or_never().is_none());
            },
        },
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(10),
            process: aktor::AktorProcess::KeepRunning,
        },
    });
    let (started, _) = started.await.er_test()?;

    thread_store_self(&started, started.clone()).await;

    let report = tokio::time::timeout(Duration::from_secs(2), started.close_now())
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
        },
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(5),
            process: aktor::AktorProcess::KeepRunning,
        },
    });
    let (started, _) = started.await.er_test()?;

    thread_spawn_self_caller(&started, started.clone()).await;

    let report = started.close_now().await;
    assert!(!report.failed(), "{report}");

    Ok(())
}

#[tokio::test]
async fn close_waits_for_spawned() -> ErTest {
    let (local, mut local_done) = tokio::sync::oneshot::channel();
    let (external, mut external_done) = tokio::sync::oneshot::channel();
    let (ended, end_saw) = tokio::sync::oneshot::channel();

    let (started, _) = start(AktorNew {
        name: "video".into(),
        kind: AktorKind::TokioThread(AktorStuck::Leave),
        start: aktor::AktorStart::Ready(async move || {
            aktor_spawn_local(
                async move {
                    aktor_stopping().stopped().await;
                    local.send(()).unwrap();
                },
                AktorJob::FinishBeforeEnd,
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

    let job = started.spawn(
        async move {
            aktor_stopping().stopped().await;
            external.send(()).unwrap();
        },
        AktorJob::FinishBeforeEnd,
    );

    started.close_now().await.into_result().er_test()?;
    tokio::time::timeout(Duration::from_secs(5), job)
        .await?
        .er_test()?;
    assert_eq!(end_saw.await?, (Ok(()), Ok(())));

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
    let (checkpoint, saved) = tokio::sync::oneshot::channel();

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
            },
            AktorNew {
                name: "writer".into(),
                kind: AktorKind::TokioThread(AktorStuck::Leave),
                start: AktorStart::Try(start_writer),
                end: async |db: Aktor<rusqlite::Connection>| save_draft(&db).await,
            },
        ),
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(5),
            process: AktorProcess::KeepRunning,
        },
    })
    .await
    .er_test()?;

    app.close_now().await.into_result().er_test()?;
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
    let group = start(AktorNew {
        name: "jobs".into(),
        kind: AktorKind::TokioThread(AktorStuck::Kill),
        start: aktor::AktorStart::Ready(async move || {
            aktor_spawn(BrokenJob(false), aktor::AktorJob::DropAtStop);
            aktor_spawn(BrokenJob(true), aktor::AktorJob::FinishBeforeEnd);
        }),
        end: (),
    });

    let report = match group.await {
        Ok((app, _)) => app.wait_until_closed().await.to_string(),
        Err((_, text)) => text,
    };
    assert_eq!(report.matches("job failed").count(), 3, "{report}");

    Ok(())
}

#[tokio::test]
async fn drop_stops() -> ErTest {
    let (stopped, saw_stop) = tokio::sync::oneshot::channel();

    let started = start(AktorNew {
        name: "owned".into(),
        kind: AktorKind::TokioThread(AktorStuck::Kill),
        start: aktor::AktorStart::Ready(async move || {
            let stopping = aktor_stopping();
            aktor_spawn_local(
                async move {
                    stopping.stopped().await;
                    stopped.send(()).unwrap();
                },
                AktorJob::FinishBeforeEnd,
            );
        }),
        end: (),
    });

    let (started, _) = started.await.er_test()?;
    assert!(!started.close_now().await.failed());

    saw_stop.await.er_test()?;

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
        let (saved, database_end) = tokio::sync::oneshot::channel();
        let database = AktorNew {
            name: "database".into(),
            kind: AktorKind::TokioThread(AktorStuck::Kill),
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
        let group = aktor_start(AktorSetup {
            actors: (database, files),
            on_close: |_| {},
            grace: aktor::AktorGrace {
                duration: Duration::from_millis(200),
                process: AktorProcess::KeepRunning,
            },
        });
        let (group, _) = group.await.er_test()?;
        let (entered, running) = tokio::sync::oneshot::channel();
        let job = group.1.spawn(
            async move {
                entered.send(()).unwrap();
                core::future::pending::<()>().await
            },
            AktorJob::FinishBeforeEnd,
        );
        tokio::time::timeout(Duration::from_secs(5), running).await??;

        let report = group.close_now().await;
        let result = tokio::time::timeout(Duration::from_secs(5), job).await?;
        assert!(matches!(result, Err((AktorJobError::Unfinished, _))));
        assert!(report.to_string().contains("spawned.rs"), "{report}");
        let saved = tokio::time::timeout(Duration::from_secs(5), database_end).await?;
        assert_eq!(saved.is_ok(), stuck == AktorStuck::Kill, "{report}");
    }

    Ok(())
}

#[tokio::test]
async fn blocking_loop_wake() -> ErTest {
    let (entered, waiting) = tokio::sync::oneshot::channel();
    let (removed, unregistered) = tokio::sync::oneshot::channel();
    let (done, observations) = tokio::sync::oneshot::channel();
    let parent = crate::support::runner_app().await;
    let group = aktor_run(
        &parent,
        aktor::AktorRunnerSetup {
            actors: aktor::AktorWorkNew {
                name: "device".into(),
                kind: AktorKind::TokioThread(aktor::AktorStuck::Leave),
                work: async move || {
                    let stopping = aktor_stopping();
                    let (wake, wait) = std::sync::mpsc::channel();
                    let guard = stopping.on_stop(move || removed.send(()).unwrap());
                    drop(guard);

                    let observed = stopping.clone();
                    let _guard = stopping.on_stop(move || {
                        wake.send((observed.is_stopping(), std::thread::current().id()))
                            .unwrap();
                        panic!("device wake");
                    });
                    entered.send(()).unwrap();
                    let (stopped, waking) = wait.recv_timeout(Duration::from_secs(5)).unwrap();

                    let owner = std::thread::current().id();
                    let (late, ran) = std::sync::mpsc::channel();
                    let _late =
                        stopping.on_stop(move || late.send(std::thread::current().id()).unwrap());
                    done.send((stopped, waking, owner, ran.try_recv())).unwrap();
                },
                job: AktorJob::DropAtStop,
            },
            grace: Duration::from_secs(5),
            on_close: |_| {},
        },
    );
    let (group, _) = group.await.er_test()?;
    waiting.await.er_test()?;
    let report = group.close_now().await;
    let (stopped, waking, owner, late) =
        tokio::time::timeout(Duration::from_secs(5), observations).await??;
    assert!(
        tokio::time::timeout(Duration::from_secs(5), unregistered)
            .await?
            .is_err()
    );
    assert!(stopped);
    assert_ne!(waking, owner);
    assert_eq!(late, Ok(owner));
    assert_eq!(report.to_string().matches("device wake").count(), 1);

    parent.close_now().await.into_result().er_test()?;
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
            process: AktorProcess::KeepRunning,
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

    let stopping = started.close_now();

    let Err((AktorJobError::Unfinished, report)) = receipt.await else {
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
    let stop = group.close_now();
    reply.await;
    assert!(!stop.await.failed());

    Ok(())
}
