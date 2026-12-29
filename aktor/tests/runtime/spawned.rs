use super::*;
use aktor::Aktor;
use core::{future::poll_fn, task::Poll};
use er::*;
use futures_util::task::AtomicWaker;
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
use support::start;
use tokio::sync::Notify;

#[tokio::test]
async fn shutdown_cancels_interruptible_job() -> ErTest {
    for _ in 0..50 {
        let app = start(support::thread_definition((), 1)).await.er_test()?;
        let job = app.spawn(
            async { aktor_stopping().stopped().await },
            AktorAtStop::CanBeCut,
        );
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
    aktor_spawn(save, AktorAtStop::MustFinish, AktorIfItEnds::OwnerGoesOn);
}

#[tokio::test]
async fn save_spawned_in_end() -> ErTest {
    let saved = Arc::new(AtomicUsize::new(0));
    let state = saved.clone();
    let actor = AktorNew {
        name: "files".into(),
        kind: AktorKind::TokioThread,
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

            wake.inline
                .store(tokio::task::try_id().is_none(), Ordering::SeqCst);
            wake.ran.notify_one();
        },
        AktorAtStop::MustFinish,
        AktorIfItEnds::OwnerGoesOn,
    );
}

#[tokio::test]
async fn woken_from_outside() -> ErTest {
    let wake = Arc::new(Wake::default());
    let state = wake.clone();
    let started = start(AktorNew {
        name: "speaker".into(),
        kind: AktorKind::TokioThread,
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
    let (ended, results_at_end) = tokio::sync::oneshot::channel();

    let started = start(AktorNew {
        name: "video".into(),
        kind: AktorKind::TokioThread,
        start: aktor::AktorStart::Ready(async move || {
            aktor_spawn_local(
                async move {
                    aktor_stopping().stopped().await;
                    local.send(()).unwrap();
                },
                AktorAtStop::MustFinish,
                AktorIfItEnds::OwnerGoesOn,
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
    assert_eq!(results_at_end.await?, (Ok(()), Ok(())));

    Ok(())
}

#[aktor]
async fn save_draft(db: &mut rusqlite::Connection) {
    db.execute("INSERT INTO drafts VALUES ('last edit')", [])
        .unwrap();
}

#[tokio::test]
async fn save_in_end() -> ErTest {
    let (checkpoint, saved) = tokio::sync::oneshot::channel();

    let database = AktorNew {
        name: "database".into(),
        kind: AktorKind::TokioThread,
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
        kind: AktorKind::TokioThread,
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

type Heard = tokio::sync::mpsc::UnboundedReceiver<String>;

async fn telling_app() -> (AktorMain<Aktor<()>>, Heard) {
    let (tell, heard) = tokio::sync::mpsc::unbounded_channel();
    let setup = main_setup(Duration::from_secs(5), async |app| {
        app.start(support::thread_definition((), 1), ()).await
    });
    let app = aktor_main(AktorMainSetup {
        on_failure: Box::new(move |(_, report)| tell.send(report).unwrap()),
        ..setup
    });

    (app.await.unwrap(), heard)
}

async fn answers(app: &AktorMain<Aktor<()>>) -> bool {
    app.spawn(async {}, AktorAtStop::CanBeCut).await.is_ok()
}

#[tokio::test]
async fn independent_job_panics() -> ErTest {
    if std::env::var_os("AKTOR_TEST_CASE").is_none() {
        support::run_test("spawned::independent_job_panics", "own process");

        return Ok(());
    }

    let (app, mut heard) = telling_app().await;
    drop(app.spawn(BrokenJob(true), AktorAtStop::MustFinish));

    for _ in 0..2 {
        let report = soon("nobody told the app", heard.recv()).await.er_test()?;
        assert!(report.contains("job failed"), "{report}");
    }
    assert!(answers(&app).await);

    Ok(())
}

#[tokio::test]
async fn unread_job_failure() -> ErTest {
    let (app, mut heard) = telling_app().await;
    drop(app.spawn(
        async { Err::<(), _>(((), String::from("write failed"))) },
        AktorAtStop::MustFinish,
    ));

    let report = soon("nobody told the app", heard.recv()).await.er_test()?;
    assert!(report.contains("write failed"), "{report}");
    assert!(answers(&app).await);

    Ok(())
}

#[tokio::test]
async fn read_job_failure() -> ErTest {
    let (app, mut heard) = telling_app().await;
    let full = app.spawn(
        async { Err::<(), _>((85, String::from("disk full"))) },
        AktorAtStop::MustFinish,
    );

    let failed = Err((AktorWentError::Failed(85), "disk full".into()));
    assert_eq!(full.await, failed);
    app.close_now().await.er_test()?;
    assert!(heard.recv().await.is_none());

    Ok(())
}

#[tokio::test]
async fn unsaved_job_is_in_the_report() -> ErTest {
    let (app, _heard) = telling_app().await;
    let save = async {
        aktor_stopping().stopped().await;
        Err::<(), _>(((), String::from("disk full")))
    };
    drop(app.spawn(save, AktorAtStop::MustFinish));

    let report = app.close_now().await.unwrap_err().1;
    assert!(report.contains("disk full"), "{report}");

    Ok(())
}

#[tokio::test]
async fn stopped_job() -> ErTest {
    let (actor, _group) = thread_actor((), 1).await;
    let job = actor.spawn(core::future::pending::<()>(), AktorAtStop::MustFinish);

    job.stop();
    let result = soon("the job outlived its stop", job).await;
    er_assert_err!(result, AktorWentError::Stopped);

    Ok(())
}

#[tokio::test]
async fn blocking_loop_wake() -> ErTest {
    let (entered, waiting) = tokio::sync::oneshot::channel();
    let (done, late_ran) = tokio::sync::oneshot::channel();
    let parent = support::runner_app().await;
    let group = aktor_empty_runner(&parent, AktorOnClose::Return);
    let device = aktor_thread_async(
        &group,
        thread_setup("device", AktorAtStop::CanBeCut),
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
    let started = aktor_main(main_setup(Duration::ZERO, async |app| {
        app.start(support::thread_definition((), 1), ()).await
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
    let Err((AktorWentError::StillRunning, report)) = cut else {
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
        AktorIfItEnds::OwnerGoesOn,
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
#[aktor]
async fn upload(pictures: &mut u32) -> u32 {
    *pictures += 1;
    aktor_spawn(
        async { panic!("upload failed") },
        AktorAtStop::CanBeCut,
        AktorIfItEnds::OwnerGoesOn,
    );
    tokio::time::sleep(Duration::from_millis(20)).await;

    *pictures += 1;
    *pictures
}

#[cfg(feature = "local")]
macro_rules! on_every_kind {
    ($check:ident) => {{
        let executor = tokio::task::LocalSet::new();
        let checks = executor.run_until(async {
            $check!(main_setup(), AktorKind::TokioThread);
            $check!(
                main_setup(),
                AktorKind::TokioTask {
                    runtime: tokio::runtime::Handle::current()
                }
            );
            $check!(
                main_setup(),
                AktorKind::TokioLocal {
                    executor: &executor
                }
            );
            $check!(local_setup(local::clock::Tokio), AktorKind::Local);

            ErTest::Ok(())
        });
        tokio::time::timeout(Duration::from_secs(10), checks).await?
    }};
}

#[cfg(feature = "local")]
#[tokio::test]
async fn job_panic_leaves_the_actor() -> ErTest {
    macro_rules! check {
        ($setup:ident($($clock:expr)?), $kind:expr) => {{
            let actor = AktorNew {
                name: "storage".into(),
                kind: $kind,
                start: AktorStart::Ready(async || 0_u32),
                end: (),
            };
            let app = aktor_main($setup($($clock,)? Duration::from_secs(5), async |app| {
                app.start(actor, ()).await
            }))
            .await
            .er_test()?;

            assert_eq!(upload(&app).await, 2);
            assert_eq!(upload(&app).await, 4);
            app.close_now().await.er_test()?;
        }};
    }

    on_every_kind!(check)
}

#[cfg(feature = "local")]
#[derive(Clone, Copy, Debug)]
enum Sync {
    Returns,
    Fails,
    Panics,
}
#[cfg(feature = "local")]
impl Sync {
    async fn run(self) -> Result<(), ((), String)> {
        tokio::task::yield_now().await;

        match self {
            Self::Returns => Ok(()),
            Self::Fails => Err(((), String::from("no network"))),
            Self::Panics => panic!("bad json"),
        }
    }
}

#[cfg(feature = "local")]
#[aktor]
fn sync(_: &mut (), ends: Sync, if_it_ends: AktorIfItEnds) {
    aktor_spawn(ends.run(), AktorAtStop::CanBeCut, if_it_ends);
}

#[cfg(feature = "local")]
#[tokio::test]
async fn job_closes_the_owner() -> ErTest {
    macro_rules! check {
        ($setup:ident($($clock:expr)?), $kind:expr) => {
            for (if_it_ends, ends, failed) in [
                (AktorIfItEnds::OwnerCloses, Sync::Returns, false),
                (AktorIfItEnds::OwnerCloses, Sync::Fails, true),
                (AktorIfItEnds::OwnerCloses, Sync::Panics, true),
                (AktorIfItEnds::OwnerFails, Sync::Returns, true),
                (AktorIfItEnds::OwnerFails, Sync::Fails, true),
                (AktorIfItEnds::OwnerFails, Sync::Panics, true),
            ] {
                let actor = AktorNew {
                    name: "calendar".into(),
                    kind: $kind,
                    start: AktorStart::Ready(async || ()),
                    end: (),
                };
                let app = aktor_main($setup($($clock,)? Duration::from_secs(5), async |app| {
                    let calendar = app.start(actor, ()).await;
                    sync(&calendar, ends, if_it_ends).await;
                    tokio::time::sleep(Duration::from_millis(5)).await;
                    calendar
                }))
                .await
                .er_test()?;

                let closed = app.closed().await;
                assert_eq!(closed.is_err(), failed, "{if_it_ends:?} {ends:?} {closed:?}");
            }
        };
    }

    on_every_kind!(check)
}

#[cfg(feature = "local")]
#[tokio::test]
async fn job_aborts_the_start() -> ErTest {
    macro_rules! check {
        ($setup:ident($($clock:expr)?), $kind:expr) => {
            for ends in [Sync::Returns, Sync::Fails, Sync::Panics] {
                let actor = AktorNew {
                    name: "calendar".into(),
                    kind: $kind,
                    start: AktorStart::Ready(async move || {
                        aktor_spawn(ends.run(), AktorAtStop::CanBeCut, AktorIfItEnds::OwnerFails);
                        core::future::pending::<()>().await
                    }),
                    end: (),
                };
                let app = aktor_main($setup($($clock,)? Duration::from_secs(5), async |app| {
                    app.start(actor, ()).await
                }))
                .await;

                assert!(app.is_err());
            }
        };
    }

    on_every_kind!(check)
}

#[cfg(feature = "local")]
#[tokio::test]
async fn job_ends_while_closing() -> ErTest {
    macro_rules! check {
        ($setup:ident($($clock:expr)?), $kind:expr) => {
            for (ends, failed) in [
                (Sync::Returns, false),
                (Sync::Fails, true),
                (Sync::Panics, true),
            ] {
                let actor = AktorNew {
                    name: "calendar".into(),
                    kind: $kind,
                    start: AktorStart::Ready(async move || {
                        let last = async move {
                            aktor_stopping().stopped().await;
                            ends.run().await
                        };
                        aktor_spawn(last, AktorAtStop::MustFinish, AktorIfItEnds::OwnerFails);
                    }),
                    end: (),
                };
                let app = aktor_main($setup($($clock,)? Duration::from_secs(5), async |app| {
                    app.start(actor, ()).await
                }))
                .await
                .er_test()?;

                let closed = app.close_now().await;
                assert_eq!(closed.is_err(), failed, "{ends:?} {closed:?}");
            }
        };
    }

    on_every_kind!(check)
}

#[tokio::test(flavor = "multi_thread")]
async fn answer_during_a_cut() {
    use std::task::{Context, Poll, Waker};
    use std::time::Instant;

    for round in 0..20 {
        let app = aktor_main(main_setup(Duration::from_millis(2), async |app| {
            app.start(support::thread_definition((), 1), ()).await
        }))
        .await
        .unwrap();
        let mut answers: Vec<_> = (0..24)
            .map(|job| {
                let alive = Arc::new(());
                let held = Arc::downgrade(&alive);
                let save = async move {
                    let _alive = alive;
                    aktor_stopping().stopped().await;
                    let wait = Duration::from_micros(1500 + (job * 61 + round * 17) % 1100);
                    let until = Instant::now() + wait;
                    while Instant::now() < until {
                        tokio::task::yield_now().await;
                    }
                };
                (app.spawn(save, AktorAtStop::MustFinish), held)
            })
            .collect();

        let closing = app.close_now();
        while !answers.is_empty() {
            let mut cx = Context::from_waker(Waker::noop());
            answers.retain_mut(|(answer, held)| {
                let Poll::Ready(went) = answer.poll_unpin(&mut cx) else {
                    return true;
                };
                let running = matches!(went, Err((AktorWentError::StillRunning, _)));
                assert!(running || held.upgrade().is_none(), "{went:?} but not gone");
                false
            });
        }
        drop(closing.await);
    }
}

#[cfg(feature = "local")]
#[tokio::test]
async fn stopped_job_is_gone() -> ErTest {
    macro_rules! check {
        ($setup:ident($($clock:expr)?), $kind:expr) => {{
            let actor = AktorNew {
                name: "calendar".into(),
                kind: $kind,
                start: AktorStart::Ready(async || ()),
                end: (),
            };
            let app = aktor_main($setup($($clock,)? Duration::from_secs(5), async |app| {
                app.start(actor, ()).await
            }))
            .await
            .er_test()?;
            let (hold, mut held) = tokio::sync::oneshot::channel::<()>();
            let job = app.spawn(
                async move {
                    let _hold = hold;
                    core::future::pending::<()>().await
                },
                AktorAtStop::CanBeCut,
            );

            job.stop();
            er_assert_err!(job.await, AktorWentError::Stopped);
            assert_eq!(held.try_recv(), Err(tokio::sync::oneshot::error::TryRecvError::Closed));
        }};
    }

    on_every_kind!(check)
}

#[cfg(feature = "local")]
#[tokio::test]
async fn quit_stops_jobs_first() -> ErTest {
    macro_rules! check {
        ($setup:ident($($clock:expr)?), $kind:expr) => {{
            let (hold, held) = tokio::sync::oneshot::channel::<()>();
            let first = AktorNew {
                name: "refresh".into(),
                kind: $kind,
                start: AktorStart::Ready(async move || {
                    let refresh = async move {
                        let _hold = hold;
                        core::future::pending::<()>().await
                    };
                    aktor_spawn(refresh, AktorAtStop::CanBeCut, AktorIfItEnds::OwnerGoesOn);
                }),
                end: (),
            };
            let last = AktorNew {
                name: "calendar".into(),
                kind: $kind,
                start: AktorStart::Ready(async || ()),
                end: async move |()| drop(held.await),
            };
            let app = aktor_main($setup($($clock,)? Duration::from_secs(5), async |app| {
                drop(app.start(first, ()).await);
                drop(app.start(last, ()).await);
            }))
            .await
            .er_test()?;

            app.close_now().await.er_test()?;
        }};
    }

    on_every_kind!(check)
}

#[cfg(feature = "local")]
struct Broken;
#[cfg(feature = "local")]
impl Drop for Broken {
    fn drop(&mut self) {
        panic!("broken drop");
    }
}

#[cfg(feature = "local")]
#[aktor]
fn fail_loudly(_: &mut ()) {
    let failed = async { Err::<(), _>((Broken, String::from("disk full"))) };
    aktor_spawn(failed, AktorAtStop::CanBeCut, AktorIfItEnds::OwnerCloses);
}

#[cfg(feature = "local")]
#[tokio::test]
async fn failure_before_its_drop() -> ErTest {
    macro_rules! check {
        ($setup:ident($($clock:expr)?), $kind:expr) => {{
            let actor = AktorNew {
                name: "calendar".into(),
                kind: $kind,
                start: AktorStart::Ready(async || ()),
                end: (),
            };
            let app = aktor_main($setup($($clock,)? Duration::from_secs(5), async |app| {
                app.start(actor, ()).await
            }))
            .await
            .er_test()?;

            drop(fail_loudly(&app).push());
            let report = app.closed().await.unwrap_err().1;
            assert!(report.contains("disk full"), "{report}");
        }};
    }

    on_every_kind!(check)
}

#[tokio::test]
async fn unread_never_ran() -> ErTest {
    let (app, mut heard) = telling_app().await;
    let runner = aktor_runner(
        &app,
        runner_setup(async |runner| runner.start(support::thread_definition((), 1), ()).await),
    )
    .await
    .er_test()?;
    let closed = (*runner).clone();
    runner.close_now().await.er_test()?;

    drop(closed.spawn(async {}, AktorAtStop::MustFinish));
    let report = soon("nobody told the app", heard.recv()).await.er_test()?;
    assert!(report.contains("closed already"), "{report}");
    Ok(())
}
