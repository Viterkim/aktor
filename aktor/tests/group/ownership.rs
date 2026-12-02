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
            hooks: AktorHooks::NONE,
            capacity: 32,
        },
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(1),
            stuck: aktor::AktorGroupStuck::KeepRunning,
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
        let grace = || aktor::AktorGrace {
            duration: Duration::from_millis(80),
            stuck: aktor::AktorGroupStuck::KeepRunning,
        };
        let actor = || AktorNew {
            name: "blocked owner".into(),
            kind: AktorKind::StdThread(AktorStuck::Leave),
            start: aktor::AktorStart::Ready(async || ()),
            end: (),
            hooks: AktorHooks::NONE,
            capacity: 1,
        };
        let (blocked, _) = aktor_start(AktorSetup {
            actors: actor(),
            grace: grace(),
            on_close: |_| {},
        })
        .await
        .er_test()?;
        let (other, _) = aktor_start(AktorSetup {
            actors: actor(),
            grace: grace(),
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

        blocked.close_now();
        waiting.await?;
        other.close_now();
        tokio::time::timeout(Duration::from_secs(2), other.wait_until_closed())
            .await?
            .into_result()
            .er_test()?;
        let report =
            tokio::time::timeout(Duration::from_secs(2), blocked.wait_until_closed()).await?;
        assert!(report.failed());

        release.send(())?;
        drop(guard);
    }
    Ok(())
}

#[tokio::test]
async fn drop_group() -> ErTest {
    for return_error in [false, true] {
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
                hooks: AktorHooks::NONE,
                capacity: 32,
            },
            on_close: |_| {},
            grace: aktor::AktorGrace {
                duration: Duration::from_secs(1),
                stuck: aktor::AktorGroupStuck::KeepRunning,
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

        if return_error {
            let startup = async move {
                let _actors = started;
                Err::<(), _>(io::Error::other("application setup failed"))
            };

            er_assert_err!(startup.await, error if error.kind() == io::ErrorKind::Other);
        } else {
            drop(started);
        }

        tokio::task::yield_now().await;
        assert!(!cleaned.load(Ordering::SeqCst));
        release.send(()).unwrap();
        let report = tokio::time::timeout(Duration::from_secs(2), closing)
            .await
            .er_test()?;
        assert!(
            report.to_string().contains("detached main still serves"),
            "{report}"
        );
        assert!(cleaned.load(Ordering::SeqCst));
    }

    Ok(())
}

#[test]
fn stop_before_start() -> ErTest {
    if std::env::var_os("AKTOR_TEST_CASE").is_some() {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .er_test()?
            .block_on(async {
                {
                    let started = aktor::aktor_start(aktor::AktorSetup {
                        actors: (),
                        on_close: |_| {},
                        grace: aktor::AktorGrace {
                            duration: Duration::from_millis(20),
                            stuck: aktor::AktorGroupStuck::KeepRunning,
                        },
                    });
                    let (started, _) = started.await.er_test()?;
                    let completion = started.wait_until_closed();
                    started.close_now();
                    started.close_now();
                    assert!(!completion.await.failed());
                    started.close_now();
                    assert!(!started.wait_until_closed().await.failed());
                    tokio::time::sleep(Duration::from_millis(40)).await;
                }

                ErTest::Ok(())
            })?;

        return Ok(());
    }

    let output = support::run_test("ownership::stop_before_start", "early stop");

    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );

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
            hooks: AktorHooks::NONE,
            capacity: 1,
        },
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(1),
            stuck: aktor::AktorGroupStuck::KeepRunning,
        },
    })
    .await
    .er_test()?;

    actors.close_now();
    entered.await.er_test()?;
    let during_end = futures_util::FutureExt::now_or_never(
        actors.spawn(async {}, aktor::AktorJob::FinishBeforeEnd),
    );
    release.send(()).er_test()?;
    assert!(!actors.wait_until_closed().await.failed());

    let after_end = actors.spawn(async {}, aktor::AktorJob::DropAtStop).await;
    for result in [during_end.er_test()?, after_end] {
        let failure = er_assert_err!(result);
        assert_eq!(failure.0, aktor::AktorJobError::Dropped);
    }

    Ok(())
}

#[tokio::test]
async fn late_runner_callback() -> ErTest {
    let Ok(case) = std::env::var("AKTOR_TEST_CASE") else {
        for case in ["dropped", "waited", "cancelled wait", "panic"] {
            let output = support::run_test("ownership::late_runner_callback", case);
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
    let app = crate::support::runner_app().await;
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
        let closed = runner.wait_until_closed();
        runner.close_now();
        closed.await.into_result().er_test()?;
    } else {
        drop(runner);
    }

    app.close_now();
    let closed = app.wait_until_closed().await;
    drop(cancelled);

    closed.into_result().er_test()
}
