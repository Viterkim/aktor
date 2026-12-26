use super::*;
use er::*;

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
        let actor = || AktorNew {
            name: "blocked owner".into(),
            kind: AktorKind::StdThread {
                stuck: AktorStuck::Leave,
            },
            start: aktor::AktorStart::Ready(async || ()),
            end: (),
        };
        let blocked = aktor_main(AktorMainSetup {
            start: async |app| app.start(actor(), ()).await,
            process: aktor::AktorProcess::KeepRunning,
            grace: Duration::from_millis(80),
            on_failure: Box::new(|(_, report)| eprintln!("{report}")),
            on_close: Box::new(|_| {}),
        })
        .await
        .er_test()?;
        let other = aktor_main(AktorMainSetup {
            start: async |app| app.start(actor(), ()).await,
            process: aktor::AktorProcess::KeepRunning,
            grace: Duration::from_secs(5),
            on_failure: Box::new(|(_, report)| eprintln!("{report}")),
            on_close: Box::new(|_| {}),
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
            .er_test()?;
        let closed = tokio::time::timeout(Duration::from_secs(2), closing).await?;
        assert!(closed.is_err());

        release.send(())?;
        drop(guard);
    }
    Ok(())
}

#[tokio::test]
async fn drop_group() -> ErTest {
    let started = start(support::thread_actor((), 1)).await;
    let closing = started.closed();
    let (release, gate) = tokio::sync::oneshot::channel();
    started.spawn(
        async move {
            gate.await.unwrap();
            Err::<(), _>(((), "detached main still serves".to_owned()))
        },
        aktor::AktorAtStop::CanBeCut,
    );

    drop(started);
    release.send(()).unwrap();
    let report = tokio::time::timeout(Duration::from_secs(2), closing)
        .await
        .er_test()?
        .unwrap_err()
        .1;
    assert!(
        report.to_string().contains("detached main still serves"),
        "{report}"
    );

    Ok(())
}

#[tokio::test]
async fn closed_actor_refuses_jobs() -> ErTest {
    let (ending, entered) = tokio::sync::oneshot::channel();
    let (release, wait) = tokio::sync::oneshot::channel();
    let actors = start(AktorNew {
        name: "closed jobs".into(),
        kind: AktorKind::TokioThread {
            stuck: AktorStuck::Cancel,
        },
        start: aktor::AktorStart::Ready(async || ()),
        end: async move |()| {
            ending.send(()).unwrap();
            wait.await.unwrap();
        },
    })
    .await;

    let closing = actors.close_now();
    entered.await.er_test()?;
    let during_end = actors.spawn(async {}, aktor::AktorAtStop::CanBeCut).await;
    release.send(()).er_test()?;
    closing.await.er_test()?;

    let after_end = actors.spawn(async {}, aktor::AktorAtStop::MustFinish).await;
    assert_eq!(during_end.unwrap_err().0, aktor::AktorJobError::Stopped);
    assert_eq!(after_end.unwrap_err().0, aktor::AktorJobError::NeverRan);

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
    let app = aktor_main(AktorMainSetup {
        start: async |_| {},
        on_failure: Box::new(|(_, report)| eprintln!("{report}")),
        on_close: Box::new(|_| {}),
        grace: Duration::from_secs(1),
        process: aktor::AktorProcess::Exit,
    })
    .await
    .er_test()?;

    let runner = aktor::aktor_runner(
        &app,
        aktor::AktorRunnerSetup {
            start: async |_| {},
            grace: AktorGrace::Own(Duration::from_millis(150)),
            on_close: AktorOnClose::Tell(Box::new(move |_| {
                if panics {
                    panic!("runner close handler failed");
                }

                loop {
                    std::thread::park();
                }
            })),
        },
    )
    .await
    .er_test()?;

    let cancelled = (case == "cancelled wait").then(|| runner.closed());
    if case == "waited" {
        runner.close_now().await.er_test()?;
    } else {
        drop(runner);
    }

    drop(cancelled);
    drop(app.close_now().await);
    panic!("the close wait returned before the process exited");
}

#[tokio::test]
async fn late_failures_are_told() -> ErTest {
    const LATE: usize = 32;

    if std::env::var_os("AKTOR_TEST_CASE").is_none() {
        let name = "ownership::late_failures_are_told";
        let output = support::process::run_process(name, "threads");
        let stderr = String::from_utf8(output.stderr).er_test()?;
        assert_eq!(stderr.matches("late save failed").count(), LATE, "{stderr}");

        return Ok(());
    }

    let (sent, received) = std::sync::mpsc::channel::<aktor::AktorMain<()>>();
    let app = aktor_main(AktorMainSetup {
        start: async |_| {},
        on_failure: Box::new(|(_, report)| eprintln!("{report}")),
        on_close: Box::new(move |_| {
            let app = received.recv().unwrap();
            std::thread::scope(|threads| {
                for _ in 0..LATE {
                    threads.spawn(|| {
                        let error = std::io::Error::other("late save failed");
                        app.close_with(Err::<(), _>(error));
                    });
                }
            });
        }),
        grace: Duration::from_secs(5),
        process: aktor::AktorProcess::Exit,
    })
    .await
    .er_test()?;

    sent.send(app.clone())?;
    let error = std::io::Error::other("disk full");
    drop(app.close_with(Err::<(), _>(error)).await);
    panic!("the close wait returned before the process exited");
}

#[tokio::test]
async fn error_after_the_report() -> ErTest {
    if std::env::var_os("AKTOR_TEST_CASE").is_none() {
        let output = support::process::run_process("ownership::error_after_the_report", "quit");
        let stderr = String::from_utf8(output.stderr).er_test()?;
        assert!(stderr.contains("disk full"), "{stderr}");

        return Ok(());
    }

    let (told, closed) = tokio::sync::oneshot::channel();
    let app = aktor_main(AktorMainSetup {
        start: async |app| app.start(support::thread_actor((), 1), ()).await,
        on_failure: Box::new(|(_, report)| eprintln!("{report}")),
        on_close: Box::new(move |_| told.send(()).unwrap()),
        grace: Duration::from_secs(2),
        process: aktor::AktorProcess::Exit,
    })
    .await
    .er_test()?;

    let signal = app.clone();
    tokio::spawn(async move { signal.close_now().await });
    closed.await?;
    tokio::time::sleep(Duration::from_millis(20)).await;
    let error = std::io::Error::other("disk full");
    drop(app.close_with(Err::<(), _>(error)).await);
    panic!("the close wait returned before the process exited");
}
