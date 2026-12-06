#![cfg(all(feature = "tokio", not(target_family = "wasm")))]

#[path = "../support/call.rs"]
mod closure;
mod ownership;
mod startup;
mod watchdog;
use aktor::{AktorHooks, AktorKind, AktorNew, AktorSetup, AktorStuck, aktor_start};
use closure::call;
use er::*;
use std::{
    io,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::sync::Notify;

#[path = "../support/mod.rs"]
pub mod support;

#[cfg(feature = "testing")]
#[tokio::test]
async fn call_timeout() -> ErTest {
    let started = aktor_start(AktorSetup {
        actors: support::thread_actor(0usize, 1),
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(1),
            process: aktor::AktorProcess::KeepRunning,
        },
    });
    let (started, _) = started.await.er_test()?;
    let actor = &started;

    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let inside = entered.clone();
    let finish = release.clone();
    let mut running = call(actor, async move |state| {
        inside.notify_one();
        finish.notified().await;
        *state += 1;
        *state
    })
    .send()
    .await;

    entered.notified().await;

    let timeout = er_assert_err!(running.timeout(Duration::from_millis(5)).await);

    assert_eq!(timeout.duration, Duration::from_millis(5));

    let queued = call(actor, async |state| *state).send().await;
    let timeout = er_assert_err!(
        call(actor, async |state| *state += 100)
            .timeout(Duration::from_millis(5))
            .await
    );

    assert_eq!(timeout.duration, Duration::from_millis(5));

    release.notify_one();
    assert_eq!(running.await, 1);
    assert_eq!(queued.await, 1);

    started.close_now().await.into_result().er_test()?;

    Ok(())
}

#[cfg(feature = "testing")]
#[tokio::test]
async fn failure_report() -> ErTest {
    #[derive(Er)]
    struct FlushErr;

    let (hook_count, hooks) = tokio::sync::oneshot::channel();
    let after = Arc::new(AtomicBool::new(false));
    let continued = after.clone();
    let started = aktor_start(AktorSetup {
        actors: AktorNew {
            name: "settings".into(),
            kind: AktorKind::TokioThread(AktorStuck::Kill),
            start: aktor::AktorStart::Ready(async || 0usize),
            end: |_| -> Result<(), (FlushErr, String)> {
                er_bail!(
                    (),
                    io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        "backup folder is read only"
                    )
                )
            },
            hooks: AktorHooks::NONE,
            capacity: 2,
        },
        on_close: move |_| {
            hook_count.send(()).unwrap();
        },
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(1),
            process: aktor::AktorProcess::KeepRunning,
        },
    });
    let (started, _) = started.await.er_test()?;
    let db = &started;
    let value: Result<(), io::Error> =
        call(db, async |_| Err(io::Error::other("ordinary query error"))).await;
    er_assert_err!(value, error if error.kind() == io::ErrorKind::Other);

    let mut work = std::pin::pin!(async {
        call(db, async |_| -> () { panic!("database died") }).await;
        continued.store(true, Ordering::SeqCst);
    });

    let result = tokio::select! {
        () = &mut work => panic!("crashed actor replied"),
        report = started.wait_until_closed() => report,
    };

    let report = result.to_string();
    assert!(report.contains(file!()), "{report}");
    assert!(report.contains("FlushErr"));
    assert!(report.contains("backup folder is read only"));
    assert!(!after.load(Ordering::SeqCst));
    tokio::time::timeout(Duration::from_secs(1), hooks)
        .await?
        .er_test()?;

    Ok(())
}

#[cfg(feature = "testing")]
#[tokio::test]
async fn stop_failure() -> ErTest {
    let started = aktor_start(AktorSetup {
        actors: AktorNew {
            name: "late failure".into(),
            kind: AktorKind::TokioThread(AktorStuck::Kill),
            start: aktor::AktorStart::Ready(async || 0usize),
            end: |_| (),
            hooks: AktorHooks::NONE,
            capacity: 1,
        },
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(1),
            process: aktor::AktorProcess::KeepRunning,
        },
    });
    let (started, _) = started.await.er_test()?;
    let kill = started.clone();
    let entered = Arc::new(Notify::new());
    let proceed = Arc::new(Notify::new());
    let task_entered = entered.clone();
    let task_proceed = proceed.clone();
    let trigger = tokio::spawn(async move {
        entered.notified().await;
        kill.close_now();
        kill.close_now();
        proceed.notify_one();
    });

    call(&started, async move |_| {
        task_entered.notify_one();
        task_proceed.notified().await;
        panic!("crashed after the killswitch");
    })
    .cast()
    .await;
    let result = started.wait_until_closed().await;

    trigger.await.er_test()?;
    assert!(result.to_string().contains("crashed after the killswitch"));

    Ok(())
}

#[cfg(feature = "testing")]
#[tokio::test]
async fn deadline() -> ErTest {
    let Ok(case) = std::env::var("AKTOR_TEST_CASE") else {
        for case in [
            "cleanup",
            "operation",
            "failure",
            #[cfg(feature = "std_thread")]
            "standard cleanup",
        ] {
            let output = support::process::run_process("deadline", case);

            if case == "operation" {
                let stdout = String::from_utf8_lossy(&output.stdout);
                let stderr = String::from_utf8_lossy(&output.stderr);

                assert_eq!(output.status.code(), Some(1), "{stderr}");
                assert!(stdout.contains("cleanup started: false"), "{stdout}");
                assert!(!stderr.contains("ShutdownDeadlineReached"), "{stderr}");
                continue;
            }
            assert!(
                String::from_utf8_lossy(&output.stderr)
                    .lines()
                    .any(|line| line == "cleanup remains pending")
            );
            assert!(!output.status.success());
            #[cfg(unix)]
            {
                use std::os::unix::process::ExitStatusExt;

                assert_eq!(output.status.signal(), Some(9));
            }
        }

        return Ok(());
    };

    let operation = case == "operation";
    let cleaned = Arc::new(AtomicBool::new(false));
    let cleanup_started = cleaned.clone();
    let start = aktor::AktorStart::Ready(async || 0usize);
    let end = move |_| {
        let cleanup_started = cleanup_started.clone();

        async move {
            cleanup_started.store(true, Ordering::SeqCst);
            eprintln!("cleanup remains pending");
            // Blocked in sync code, so its grace can't cut it.
            std::thread::sleep(Duration::from_secs(3600));
        }
    };

    macro_rules! start {
        ($kind:expr) => {
            aktor_start(AktorSetup {
                actors: AktorNew {
                    name: "stalled actor".into(),
                    kind: $kind(AktorStuck::Kill),
                    start,
                    end,
                    hooks: AktorHooks::NONE,
                    capacity: 1,
                },
                grace: aktor::AktorGrace {
                    duration: Duration::from_secs(1),
                    process: aktor::AktorProcess::End,
                },
                on_close: move |_| {
                    if operation {
                        println!("cleanup started: {}", cleaned.load(Ordering::SeqCst));
                    }
                },
            })
        };
    }
    #[cfg(feature = "std_thread")]
    let actors = if case == "standard cleanup" {
        start!(AktorKind::StdThread)
    } else {
        start!(AktorKind::TokioThread)
    };
    #[cfg(not(feature = "std_thread"))]
    let actors = start!(AktorKind::TokioThread);
    let (actors, _) = actors.await.er_test()?;
    if operation {
        let entered = Arc::new(Notify::new());
        let inside = entered.clone();
        call(&actors, async move |_| {
            inside.notify_one();
            core::future::pending::<()>().await;
        })
        .cast()
        .await;

        entered.notified().await;
        actors.close_now();
    } else if case == "failure" {
        call(&actors, async |_| panic!("failed before cleanup"))
            .cast()
            .await;
    } else {
        actors.close_now();
    }
    actors.wait_until_closed().await;
    panic!("an End close returned instead of exiting")
}

#[cfg(feature = "testing")]
struct HoldWake {
    entered: Notify,
    released: std::sync::Mutex<bool>,
    resume: std::sync::Condvar,
}

#[cfg(feature = "testing")]
impl std::task::Wake for HoldWake {
    fn wake(self: Arc<Self>) {
        self.entered.notify_one();

        let mut released = self.released.lock().unwrap();

        while !*released {
            released = self.resume.wait(released).unwrap();
        }
    }
}

#[cfg(feature = "testing")]
struct ResumeWake(Arc<HoldWake>);

#[cfg(feature = "testing")]
impl Drop for ResumeWake {
    fn drop(&mut self) {
        *self.0.released.lock().unwrap() = true;
        self.0.resume.notify_one();
    }
}

#[cfg(feature = "testing")]
#[tokio::test]
async fn latest_failure() -> ErTest {
    use aktor::latest::{SendLatest, Session};
    use std::{
        future::Future,
        task::{Context, Waker},
    };

    let started = aktor_start(AktorSetup {
        actors: AktorNew {
            name: "latest search".into(),
            kind: AktorKind::TokioThread(AktorStuck::Kill),
            start: aktor::AktorStart::Ready(async || 0u32),
            end: |_| (),
            hooks: AktorHooks::NONE,
            capacity: 1,
        },
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(1),
            process: aktor::AktorProcess::KeepRunning,
        },
    });
    let (started, _) = started.await.er_test()?;
    let wake = Arc::new(HoldWake {
        entered: Notify::new(),
        released: std::sync::Mutex::new(false),
        resume: std::sync::Condvar::new(),
    });

    let resume = ResumeWake(wake.clone());
    {
        let release = Arc::new(Notify::new());
        let inside = release.clone();
        let (sender, mut results) = started.session(
            aktor::operation::Operation {
                name: "failing search",
                caller: std::panic::Location::caller(),
            },
            async move |_: &mut u32, ()| {
                inside.notified().await;
                panic!("search handler exploded");
            },
        );

        sender.send(());

        let waker = Waker::from(wake.clone());
        let next = results.next();

        tokio::pin!(next);
        assert!(
            next.as_mut()
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        release.notify_one();
        wake.entered.notified().await;

        // The actor is held in close(), before its panic collector can run.
        assert!(
            next.as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );

        drop(resume);
    }
    let result = started.wait_until_closed().await;

    assert!(result.to_string().contains("search handler exploded"));

    let started = aktor_start(AktorSetup {
        actors: AktorNew {
            name: "latest output".into(),
            kind: AktorKind::TokioThread(AktorStuck::Kill),
            start: aktor::AktorStart::Ready(async move || 0usize),
            end: (),
            hooks: AktorHooks::NONE,
            capacity: 32,
        },
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(1),
            process: aktor::AktorProcess::KeepRunning,
        },
    });
    let (started, _) = started.await.er_test()?;
    let closing = started.wait_until_closed();
    let owner = &started;
    let (sender, mut results) = owner.session(
        aktor::operation::Operation {
            name: "failed output",
            caller: std::panic::Location::caller(),
        },
        async |_: &mut usize, ()| -> usize { panic!("original latest failure") },
    );

    sender.send(());

    let report = closing.await;
    assert!(futures_util::FutureExt::now_or_never(results.next()).is_none());
    assert!(report.to_string().contains("original latest failure"));

    Ok(())
}

#[tokio::test]
async fn cleanup_failure() -> ErTest {
    let (completed, hook) = tokio::sync::oneshot::channel();
    let started = aktor_start(AktorSetup {
        actors: (
            AktorNew {
                name: "storage".into(),
                kind: AktorKind::TokioThread(AktorStuck::Kill),
                start: aktor::AktorStart::Ready(async || ()),
                end: |_| Err::<(), _>(((), String::from("could not flush"))),
                hooks: AktorHooks::NONE,
                capacity: 32,
            },
            AktorNew {
                name: "audio".into(),
                kind: AktorKind::TokioThread(AktorStuck::Kill),
                start: aktor::AktorStart::Ready(async move || 17usize),
                end: (),
                hooks: AktorHooks::NONE,
                capacity: 32,
            },
        ),
        on_close: move |_| {
            completed.send(()).unwrap();
        },
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(1),
            process: aktor::AktorProcess::KeepRunning,
        },
    });
    let (started, _) = started.await.er_test()?;
    let report = tokio::time::timeout(Duration::from_secs(1), started.close_now()).await?;

    tokio::time::timeout(Duration::from_secs(1), hook)
        .await?
        .er_test()?;
    assert_eq!(report.to_string().matches("could not flush").count(), 1);
    assert!(report.to_string().contains("storage"));
    Ok(())
}
