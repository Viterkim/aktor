use super::*;
use std::convert::Infallible;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::time::Duration;
use tokio::sync::{Notify, mpsc, oneshot};

#[aktor]
async fn count(state: &u32) -> u32 {
    *state
}

#[aktor]
async fn crash(_state: &mut u32, entered: Arc<Notify>, release: oneshot::Receiver<()>) {
    entered.notify_one();
    release.await.unwrap();
    panic!("owner failed");
}

struct Held(Arc<AtomicUsize>);
impl Drop for Held {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

struct App {
    db: Aktor<u32>,
    jobs: Aktor<()>,
}

#[tokio::test]
async fn crash_drops_everybody_who_waits() -> ErTest {
    let disposed = Arc::new(AtomicUsize::new(0));
    let seen = disposed.clone();
    let (end, ended) = oneshot::channel();
    let db = AktorNew {
        name: "application database".into(),
        kind: AktorKind::TokioThread {
            stuck: AktorStuck::Cancel,
        },
        start: aktor::AktorStart::Ready(async || 0_u32),
        end: move |_| end.send(seen.load(Ordering::SeqCst)).unwrap(),
    };
    let app = aktor_main(AktorMainSetup {
        start: async |app| -> Result<App, Infallible> {
            let db = app.start(db, ()).await;
            let jobs = app.start(support::thread_actor((), 3), ()).await;

            Ok(App { db, jobs })
        },
        on_failure: Box::new(|(_, report)| eprintln!("{report}")),
        on_close: Box::new(|_| {}),
        grace: Duration::from_secs(2),
        process: aktor::AktorProcess::KeepRunning,
    })
    .await
    .er_test()?;

    let entered = Arc::new(Notify::new());
    let (release, released) = oneshot::channel();
    let mut reply = Some(crash(&app.db, entered.clone(), released).push());
    entered.notified().await;

    let (answer, mut answers) = mpsc::unbounded_channel();
    let (ready, mut started) = mpsc::channel(4);
    for _ in 0..3 {
        let held = Held(disposed.clone());
        let handle = app.db.clone();
        let ready = ready.clone();
        let reply = reply.take();
        let answer = answer.clone();
        app.jobs.spawn(
            async move {
                let _held = held;
                ready.send(()).await.unwrap();

                match reply {
                    Some(reply) => reply.await,
                    None => {
                        let _ = count(&handle).await;
                    }
                }
                answer.send(()).unwrap();
            },
            AktorAtStop::CanBeCut,
        );
    }

    let held = Held(disposed);
    let handle = app.db.clone();
    let outside = aktor_empty_runner(
        &app,
        AktorEmptyRunnerSetup {
            on_close: AktorOnClose::ToApp,
            grace: AktorGrace::Own(Duration::from_secs(1)),
        },
    );
    aktor_task(
        &outside,
        AktorTaskSetup {
            name: "outside query".into(),
            kind: AktorTaskKind::Tokio(tokio::runtime::Handle::current()),
            life: AktorLife::EndsOwner,
            at_stop: AktorAtStop::CanBeCut,
        },
        async move |_| {
            let _held = held;
            ready.send(()).await.unwrap();
            let _ = count(&handle).await;
            answer.send(()).unwrap();
        },
        |_| {},
    );
    for _ in 0..4 {
        started.recv().await.er_test()?;
    }

    release.send(()).er_test()?;
    let dropped = tokio::time::timeout(Duration::from_secs(5), ended).await??;
    assert_eq!(dropped, 4);
    let answered = tokio::time::timeout(Duration::from_secs(5), answers.recv()).await?;
    assert_eq!(answered, None);
    Ok(())
}

#[aktor]
async fn until_closing(_: &u32) {
    aktor_stopping().stopped().await;
}

#[derive(Er)]
struct WatchErr;
async fn watch(player: AktorInRunner<Aktor<u32>>) -> ErResult<(), WatchErr> {
    aktor_stopping().stopped().await;
    loop {
        until_closing(&player).await.er(())?;
    }
}

#[tokio::test]
async fn quit_is_clean() -> ErTest {
    for ended_before in [false, true] {
        let app = start(support::thread_actor(0_u32, 1)).await;
        let player = aktor_runner(
            &app,
            AktorRunnerSetup {
                start: async |runner| runner.start(support::thread_actor(0_u32, 1), ()).await,
                grace: AktorGrace::Own(Duration::from_secs(1)),
                on_close: AktorOnClose::ToApp,
            },
        )
        .await
        .er_test()?;
        app.spawn(watch((*player).clone()), AktorAtStop::MustFinish);
        if ended_before {
            player.close_now().await.er_test()?;
        }

        let closed = app.close_now().await;
        assert_eq!(closed.is_err(), ended_before, "{closed:?}");
    }

    Ok(())
}

#[tokio::test]
async fn group_task_order() -> ErTest {
    let (after, after_closed) = oneshot::channel();
    let (finished, mut done) = oneshot::channel();
    let storage = AktorNew {
        name: "storage".into(),
        kind: AktorKind::TokioThread {
            stuck: AktorStuck::Cancel,
        },
        start: AktorStart::Ready(async || ()),
        end: async move |()| {
            done.try_recv().unwrap();
        },
    };
    let listener = AktorNew {
        name: "listener".into(),
        kind: AktorKind::TokioThread {
            stuck: AktorStuck::Cancel,
        },
        start: AktorStart::Ready(async || ()),
        end: async move |()| {
            after.send(()).unwrap();
        },
    };

    let storage = aktor_main(AktorMainSetup {
        start: async |app| {
            let storage = app.start(storage, ()).await;
            app.start(listener, ()).await;

            storage
        },
        on_failure: Box::new(|(_, report)| eprintln!("{report}")),
        on_close: Box::new(|_| {}),
        grace: Duration::from_secs(2),
        process: AktorProcess::KeepRunning,
    })
    .await
    .er_test()?;
    storage.spawn(
        async move {
            after_closed.await.unwrap();
            finished.send(()).unwrap();
        },
        AktorAtStop::MustFinish,
    );

    storage.close_now().await.er_test()?;

    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn late_task_drop() -> ErTest {
    struct WaitForCleanup {
        release: std::sync::mpsc::Receiver<()>,
        dropped: std::sync::mpsc::Sender<()>,
    }
    impl Drop for WaitForCleanup {
        fn drop(&mut self) {
            self.release.recv_timeout(Duration::from_secs(5)).unwrap();
            self.dropped.send(()).unwrap();
        }
    }

    for release_in_hook in [false, true] {
        let (release, waiting) = std::sync::mpsc::channel();
        let (dropped, finished) = std::sync::mpsc::channel();
        let (end, hook, grace) = if release_in_hook {
            (None, Some(release), Duration::from_millis(100))
        } else {
            (Some(release), None, Duration::from_secs(5))
        };

        let blocked = AktorNew {
            name: "blocked task".into(),
            kind: AktorKind::TokioThread {
                stuck: AktorStuck::Cancel,
            },
            start: AktorStart::Ready(async || ()),
            end: (),
        };
        let storage = AktorNew {
            name: "storage".into(),
            kind: AktorKind::TokioThread {
                stuck: AktorStuck::Cancel,
            },
            start: AktorStart::Ready(async || ()),
            end: async move |()| {
                if let Some(release) = end {
                    release.send(()).unwrap();
                }
            },
        };

        let blocked = aktor_main(AktorMainSetup {
            start: async |app| {
                let blocked = app.start(blocked, ()).await;
                app.start(storage, ()).await;

                blocked
            },
            on_failure: Box::new(|(_, report)| eprintln!("{report}")),
            on_close: Box::new(move |_| {
                if let Some(release) = hook {
                    release.send(()).unwrap();
                }
            }),
            grace,
            process: AktorProcess::KeepRunning,
        })
        .await
        .er_test()?;

        let hold = WaitForCleanup {
            release: waiting,
            dropped,
        };
        blocked.spawn(
            async move {
                let _held = hold;
                core::future::pending::<()>().await;
            },
            AktorAtStop::CanBeCut,
        );

        let closed = blocked.close_now().await;
        finished.recv_timeout(Duration::from_secs(5))?;

        if release_in_hook {
            assert_eq!(closed.unwrap_err().0.still_running, ["blocked task"]);
        }
    }

    Ok(())
}

#[tokio::test]
async fn closed_waits_for_observer() -> ErTest {
    let (entered, observed) = oneshot::channel();
    let (release, waiting) = std::sync::mpsc::channel();
    let app = aktor_main(AktorMainSetup {
        start: async |app| app.start(support::thread_actor(0_u32, 1), ()).await,
        on_failure: Box::new(|(_, report)| eprintln!("{report}")),
        on_close: Box::new(move |_| {
            entered.send(()).unwrap();
            waiting.recv().unwrap();
        }),
        grace: Duration::from_secs(5),
        process: AktorProcess::KeepRunning,
    })
    .await
    .er_test()?;

    drop(fail_initial(&app).push());
    tokio::time::timeout(Duration::from_secs(10), observed).await??;

    let mut closed = app.closed();
    assert!(support::poll(&mut closed).is_pending());

    release.send(()).er_test()?;
    drop(tokio::time::timeout(Duration::from_secs(10), closed).await?);

    Ok(())
}

#[aktor]
async fn fail_initial(_: &u32) {
    panic!("initial actor failure");
}
