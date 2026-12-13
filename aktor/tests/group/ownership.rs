use super::*;
use er::*;

#[cfg(feature = "testing")]
#[tokio::test]
async fn value() -> ErTest {
    let started = aktor_start(AktorSetup {
        actors: AktorNew {
            name: "counter".into(),
            kind: AktorKind::TokioThread(AktorStuck::Kill),
            start: aktor::AktorStart::Ready(async move || 7usize),
            end: |_| Err::<(), _>(((), String::from("application cleanup error"))),
        },
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(1),
            process: aktor::AktorProcess::KeepRunning,
        },
    });
    let (started, _) = started.await.er_test()?;
    let completed = started.wait_until_closed();
    let closing = started.wait_until_closed();

    let waiter = tokio::spawn(closing);

    tokio::task::yield_now().await;
    waiter.abort();
    assert!(er_assert_err!(waiter.await).is_cancelled());

    assert_eq!(call(&started, async |state| *state).await, 7);
    started.close_now();

    let report = tokio::time::timeout(Duration::from_secs(2), completed)
        .await
        .er_test()?;

    assert!(report.to_string().contains("application cleanup error"));

    Ok(())
}

#[cfg(all(feature = "testing", feature = "std_thread"))]
#[tokio::test]
async fn blocked_owner_leaves_other_groups_running() -> ErTest {
    struct ThreadExit(
        std::sync::mpsc::Receiver<()>,
        Option<tokio::sync::oneshot::Sender<()>>,
    );
    impl Drop for ThreadExit {
        fn drop(&mut self) {
            if let Some(entered) = self.1.take()
                && entered.send(()).is_ok()
            {
                let _ = self.0.recv();
            }
        }
    }
    thread_local! {
        static EXIT: std::cell::Cell<Option<ThreadExit>> = const { std::cell::Cell::new(None) };
    }

    for block_join in [false, true] {
        let grace = |duration| aktor::AktorGrace {
            duration,
            process: aktor::AktorProcess::KeepRunning,
        };
        let actor = || AktorNew {
            name: "blocked owner".into(),
            kind: AktorKind::StdThread(AktorStuck::Leave),
            start: aktor::AktorStart::Ready(async || ()),
            end: (),
        };
        let (blocked, _) = aktor_start(AktorSetup {
            actors: actor(),
            grace: grace(Duration::from_millis(80)),
            on_close: |_| {},
        })
        .await
        .er_test()?;
        let (other, _) = aktor_start(AktorSetup {
            actors: actor(),
            grace: grace(Duration::from_secs(5)),
            on_close: |_| {},
        })
        .await
        .er_test()?;
        let (release, hold) = std::sync::mpsc::channel();
        let (entered, waiting) = tokio::sync::oneshot::channel();
        let guard = call(&blocked, async move |_| {
            if block_join {
                EXIT.set(Some(ThreadExit(hold, Some(entered))));
                None
            } else {
                Some(aktor::aktor_stopping().on_stop(move || {
                    entered.send(()).unwrap();
                    hold.recv().unwrap();
                }))
            }
        })
        .await;

        let closing = blocked.close_now();
        waiting.await?;
        tokio::time::timeout(Duration::from_secs(5), other.close_now())
            .await?
            .into_result()
            .er_test()?;
        let report = tokio::time::timeout(Duration::from_secs(2), closing).await?;
        assert!(report.failed());

        release.send(())?;
        drop(guard);
    }
    Ok(())
}

#[tokio::test]
async fn drop_group() -> ErTest {
    let cleaned = Arc::new(AtomicBool::new(false));
    let cleanup = cleaned.clone();
    let started = aktor_start(AktorSetup {
        actors: AktorNew {
            name: "owned actor".into(),
            kind: AktorKind::TokioThread(AktorStuck::Kill),
            start: aktor::AktorStart::Ready(async || ()),
            end: move |_| {
                cleanup.store(true, Ordering::SeqCst);
            },
        },
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(1),
            process: aktor::AktorProcess::KeepRunning,
        },
    });
    let (started, _) = started.await.er_test()?;
    let closing = started.wait_until_closed();
    let (release, gate) = tokio::sync::oneshot::channel();
    started.spawn(
        async move {
            gate.await.unwrap();
            Err::<(), _>(((), "detached main still serves".to_owned()))
        },
        aktor::AktorJob::DropAtStop,
    );

    drop(started);
    release.send(()).unwrap();
    let report = tokio::time::timeout(Duration::from_secs(2), closing)
        .await
        .er_test()?;
    assert!(
        report.to_string().contains("detached main still serves"),
        "{report}"
    );
    assert!(cleaned.load(Ordering::SeqCst));

    Ok(())
}

#[tokio::test]
async fn closed_actor_refuses_jobs() -> ErTest {
    let (ending, entered) = tokio::sync::oneshot::channel();
    let (release, wait) = tokio::sync::oneshot::channel();
    let (actors, _) = aktor::aktor_start(aktor::AktorSetup {
        actors: AktorNew {
            name: "closed jobs".into(),
            kind: AktorKind::TokioThread(AktorStuck::Kill),
            start: aktor::AktorStart::Ready(async || ()),
            end: async move |()| {
                ending.send(()).unwrap();
                wait.await.unwrap();
            },
        },
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(1),
            process: aktor::AktorProcess::KeepRunning,
        },
    })
    .await
    .er_test()?;

    let closing = actors.close_now();
    entered.await.er_test()?;
    let during_end = futures_util::FutureExt::now_or_never(
        actors.spawn(async {}, aktor::AktorJob::FinishBeforeEnd),
    );
    release.send(()).er_test()?;
    assert!(!closing.await.failed());

    let after_end = actors.spawn(async {}, aktor::AktorJob::DropAtStop).await;
    for result in [during_end.er_test()?, after_end] {
        let failure = er_assert_err!(result);
        assert_eq!(failure.0, aktor::AktorJobError::Unfinished);
    }

    Ok(())
}

#[tokio::test]
async fn late_runner_callback() -> ErTest {
    let Ok(case) = std::env::var("AKTOR_TEST_CASE") else {
        for case in ["dropped", "waited", "cancelled wait", "panic"] {
            let output = support::process::run_process("ownership::late_runner_callback", case);
            let stderr = String::from_utf8(output.stderr).er_test()?;
            assert!(output.status.success(), "{case}: {stderr}");
            assert_eq!(
                stderr
                    .matches("AktorFailureSource::ShutdownCallback")
                    .count(),
                1,
                "{case}: {stderr}"
            );
        }

        return Ok(());
    };

    let panics = case == "panic";
    let (app, _) = aktor_start(AktorSetup {
        actors: (),
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(1),
            process: aktor::AktorProcess::End,
        },
    })
    .await
    .er_test()?;

    let (runner, _) = aktor::aktor_run(
        &app,
        aktor::AktorRunnerSetup {
            actors: (),
            grace: Duration::from_millis(150),
            on_close: async move |_| {
                if panics {
                    panic!("runner close handler failed");
                }

                core::future::pending::<()>().await;
            },
        },
    )
    .await
    .er_test()?;

    let cancelled = (case == "cancelled wait").then(|| runner.wait_until_closed());
    if case == "waited" {
        runner.close_now().await.into_result().er_test()?;
    } else {
        drop(runner);
    }

    drop(cancelled);
    app.close_now().await;
    panic!("the close wait returned before the process exited");
}
