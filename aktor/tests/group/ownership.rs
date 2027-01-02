use super::*;
use er::*;

#[cfg(all(feature = "testing", feature = "std_thread"))]
#[tokio::test]
async fn blocked_owner_isolation() -> ErTest {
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
            kind: AktorKind::StdThread,
            start: AktorStart::Ready(async || ()),
            end: (),
        };
        let blocked_app = test_app(Duration::from_millis(80));
        let blocked = aktor_start(&blocked_app, actor()).await.er_test()?;
        let other_app = test_app(Duration::from_secs(5));
        aktor_start(&other_app, actor()).await.er_test()?;

        let (release, hold) = std::sync::mpsc::channel();
        let (entered, waiting) = tokio::sync::oneshot::channel();
        let guard = call(&blocked, async move |_| {
            if block_join {
                EXIT.set(Some(ThreadExit(hold, Some(entered))));
                None
            } else {
                Some(aktor_stopping().on_stop(move || {
                    entered.send(()).unwrap();
                    hold.recv().unwrap();
                }))
            }
        })
        .await;

        let closing = blocked_app.close_now();
        waiting.await?;
        tokio::time::timeout(Duration::from_secs(5), other_app.close_now())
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
    let (actor, app) = start(support::thread_definition((), 1)).await.unwrap();

    drop(app);
    let answer = actor.spawn(async { AktorDone(85) }, AktorAtStop::CanBeCut);
    assert_eq!(answer.await, Ok(85));

    Ok(())
}

#[tokio::test]
async fn closed_actor_refuses_jobs() -> ErTest {
    let (ending, entered) = tokio::sync::oneshot::channel();
    let (release, wait) = tokio::sync::oneshot::channel();
    let (actor, app) = start(AktorNew {
        name: "closed jobs".into(),
        kind: AktorKind::TokioThread,
        start: AktorStart::Ready(async || ()),
        end: async move |()| {
            ending.send(()).unwrap();
            wait.await.unwrap();
        },
    })
    .await
    .unwrap();

    let closing = app.close_now();
    entered.await.er_test()?;
    let during_end = actor.spawn(async {}, AktorAtStop::CanBeCut).await;
    release.send(()).er_test()?;
    closing.await.er_test()?;

    let after_end = actor.spawn(async {}, AktorAtStop::MustFinish).await;
    assert_eq!(during_end.unwrap_err().0, AktorWentError::Stopped);
    assert_eq!(after_end.unwrap_err().0, AktorWentError::NeverRan);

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
    let app = aktor_app(AktorAppSetup {
        on_failure: Box::new(|(_, report)| eprintln!("{report}")),
        on_close: Box::new(|_| {}),
        grace: AktorLimit::For(Duration::from_secs(1)),
        process: AktorProcess::Exit,
    });

    let runner = aktor_runner(AktorRunnerSetup::InApp {
        app: &app,
        on_close: AktorOnClose::Tell(Box::new(move |_| {
            if panics {
                panic!("runner close handler failed");
            }

            loop {
                std::thread::park();
            }
        })),
    });

    let finished = runner.wait_until_closed();
    let cancelled = (case == "cancelled wait").then(|| runner.closed());
    if case == "waited" {
        runner.close_now().await.er_test()?;
    } else {
        drop(runner);
    }

    drop(cancelled);
    finished.await;
    drop(app.close_now().await);
    panic!("the close wait returned before the process exited");
}

#[tokio::test]
async fn concurrent_late_failures() -> ErTest {
    const LATE: usize = 32;

    if std::env::var_os("AKTOR_TEST_CASE").is_none() {
        let name = "ownership::concurrent_late_failures";
        let output = support::process::run_process(name, "threads");
        let stderr = String::from_utf8(output.stderr).er_test()?;
        assert_eq!(stderr.matches("late save failed").count(), LATE, "{stderr}");

        return Ok(());
    }

    let (sent, received) = std::sync::mpsc::channel::<AktorApp>();
    let app = aktor_app(AktorAppSetup {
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
        grace: AktorLimit::For(Duration::from_secs(5)),
        process: AktorProcess::Exit,
    });

    sent.send(app.clone())?;
    let error = std::io::Error::other("disk full");
    drop(app.close_with(Err::<(), _>(error)).await);
    panic!("the close wait returned before the process exited");
}

#[tokio::test]
async fn error_after_on_close() -> ErTest {
    if std::env::var_os("AKTOR_TEST_CASE").is_none() {
        let output = support::process::run_process("ownership::error_after_on_close", "quit");
        let stderr = String::from_utf8(output.stderr).er_test()?;
        assert!(stderr.contains("disk full"), "{stderr}");

        return Ok(());
    }

    let (notify, closed) = tokio::sync::oneshot::channel();
    let app = aktor_app(AktorAppSetup {
        on_failure: Box::new(|(_, report)| eprintln!("{report}")),
        on_close: Box::new(move |_| notify.send(()).unwrap()),
        grace: AktorLimit::For(Duration::from_secs(2)),
        process: AktorProcess::Exit,
    });
    aktor_start(&app, support::thread_definition((), 1))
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
