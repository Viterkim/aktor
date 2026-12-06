use super::*;
use er::*;

#[tokio::test]
async fn clone_can_send_to_its_session() -> ErTest {
    use aktor::latest::{SendLatest, Session};

    type Action = Box<dyn FnOnce() + Send>;
    struct Reenter(Arc<Mutex<Option<Action>>>);
    impl Clone for Reenter {
        fn clone(&self) -> Self {
            let action = self.0.lock().unwrap().take();
            if let Some(action) = action {
                action();
            }
            Self(self.0.clone())
        }
    }

    let (actor, app) = thread_actor((), 1).await;
    let action = Arc::new(Mutex::new(None));
    let reenter = Reenter(action.clone());
    let operation = aktor::operation::Operation {
        name: "update",
        caller: std::panic::Location::caller(),
    };
    let (sender, mut output) = (&actor).session(operation, async move |_: &mut (), input| {
        std::hint::black_box(&reenter);
        input
    });

    let next = sender.clone();
    *action.lock().unwrap() = Some(Box::new(move || next.send(2)));
    std::thread::spawn(move || sender.send(1));

    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), output.next()).await?,
        Some(2)
    );
    app.close_now().await.into_result().er_test()?;
    Ok(())
}

#[tokio::test]
async fn registrations() -> ErTest {
    use aktor::latest::Session;
    use futures_util::Stream;
    use std::{
        pin::Pin,
        sync::atomic::{AtomicUsize, Ordering},
        task::{Context, Wake, Waker},
    };
    struct CountWake(AtomicUsize);
    impl Wake for CountWake {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    let wake = Arc::new(CountWake(AtomicUsize::new(0)));
    let waker = Waker::from(wake.clone());
    let operation = aktor::operation::Operation {
        name: "registration",
        caller: std::panic::Location::caller(),
    };
    let (handle, app) = thread_actor(0usize, 1).await;
    let (_input, mut output) =
        (&handle).session(operation, async |_: &mut usize, input: usize| input);

    assert!(
        Pin::new(&mut output)
            .poll_next(&mut Context::from_waker(&waker))
            .is_pending()
    );

    let mut sessions = Vec::new();

    for _ in 0..512 {
        sessions.push((&handle).session(operation, async |_: &mut usize, input: usize| input));
    }

    assert_eq!(wake.0.load(Ordering::Relaxed), 0);
    app.close_now().await.into_result().er_test()?;
    assert!(wake.0.swap(0, Ordering::Relaxed) > 0);

    #[cfg(feature = "local")]
    {
        let executor = tokio::task::LocalSet::new();
        let local = executor
            .run_until(async {
                aktor_start(AktorSetup {
                    actors: AktorNew {
                        name: "registrations".into(),
                        kind: AktorKind::TokioLocal {
                            executor: &executor,
                        },
                        start: AktorStart::Ready(async || 0usize),
                        end: (),
                        hooks: AktorHooks::NONE,
                        capacity: 1,
                    },
                    on_close: |_| {},
                    grace: aktor::AktorGrace {
                        duration: Duration::from_secs(1),
                        process: aktor::AktorProcess::KeepRunning,
                    },
                })
                .await
            })
            .await
            .er_test()?
            .0;
        let (_input, mut output) =
            (&*local).session(operation, async |_: &mut usize, input: usize| input);

        assert!(
            Pin::new(&mut output)
                .poll_next(&mut Context::from_waker(&waker))
                .is_pending()
        );

        let mut sessions = Vec::new();

        for _ in 0..512 {
            sessions.push((&*local).session(operation, async |_: &mut usize, input: usize| input));
        }

        assert_eq!(wake.0.load(Ordering::Relaxed), 0);
        executor.run_until(local.close_now()).await;
        assert_eq!(wake.0.load(Ordering::Relaxed), 1);
    }

    assert!(!app.close_now().await.failed());

    Ok(())
}
use std::{
    panic::AssertUnwindSafe,
    sync::{Arc, Mutex},
};
use tokio::sync::Notify;

struct Rows(u32, std::marker::PhantomPinned);
struct QueryError(u32);
struct Database {
    started: Arc<Notify>,
    release: Arc<Notify>,
    calls: Arc<Mutex<Vec<u32>>>,
}

#[aktor(latest)]
async fn search(db: &mut Database, query: u32) -> Result<Rows, QueryError> {
    db.calls.lock().unwrap().push(query);

    if query == 1 {
        db.started.notify_one();
        db.release.notified().await;
    }

    if query == 0 {
        Err(QueryError(query))
    } else {
        Ok(Rows(query, std::marker::PhantomPinned))
    }
}

#[aktor]
async fn ordinary(_: &Database) -> usize {
    17
}

#[tokio::test]
async fn current_results() -> ErTest {
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let calls = Arc::new(Mutex::new(Vec::new()));
    let (handle, app) = thread_actor(
        Database {
            started: started.clone(),
            release: release.clone(),
            calls: calls.clone(),
        },
        1,
    )
    .await;
    let (input, mut output): (search::Sender, _) = search(&handle, 1).latest();
    started.notified().await;

    for query in 2..=1000 {
        input.send(query);
    }

    let ordinary = ordinary(&handle).send().await;

    release.notify_one();
    assert_eq!(ordinary.await, 17);

    let Some(Ok(rows)) = output.next().await else {
        panic!("latest output missing");
    };

    assert_eq!(rows.0, 1000);
    assert_eq!(*calls.lock().unwrap(), [1, 1000]);

    input.send(0);

    let Some(Err(error)) = output.next().await else {
        panic!("ordinary error missing");
    };

    assert_eq!(error.0, 0);
    input.send(7);
    drop(input);

    let Some(Ok(rows)) = output.next().await else {
        panic!("final output missing");
    };

    assert_eq!(rows.0, 7);
    assert!(output.next().await.is_none());

    assert!(!app.close_now().await.failed());

    Ok(())
}

#[tokio::test]
async fn grouped_stop_in_flight() -> ErTest {
    let entered = Arc::new(Notify::new());
    let actors = aktor_start(AktorSetup {
        actors: support::thread_actor(
            Database {
                started: entered.clone(),
                release: Arc::new(Notify::new()),
                calls: Arc::default(),
            },
            1,
        ),
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: Duration::from_millis(20),
            process: AktorProcess::KeepRunning,
        },
    });
    let (actors, _) = actors.await.er_test()?;

    let (input, mut output) = search(&actors, 1).latest();
    entered.notified().await;
    let mut next = Box::pin(output.next());
    assert!(poll(next.as_mut()).is_pending());

    assert!(actors.close_now().await.failed());
    assert!(poll(next.as_mut()).is_pending());
    drop(input);

    Ok(())
}

#[tokio::test]
async fn idle_close() -> ErTest {
    use std::{
        future::Future,
        sync::atomic::{AtomicBool, Ordering},
        task::{Context, Wake, Waker},
    };

    struct IdleWake(AtomicBool);
    impl Wake for IdleWake {
        fn wake(self: Arc<Self>) {
            self.0.store(true, Ordering::Release);
        }
    }

    let (actor, app) = thread_actor(0usize, 1).await;
    let (_input, mut output) = latest_value::latest(&actor);
    let wake = Arc::new(IdleWake(AtomicBool::new(false)));
    let waker = Waker::from(wake.clone());
    let mut next = Box::pin(output.next());

    assert!(
        next.as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );

    app.close_now().await.into_result().er_test()?;
    assert!(wake.0.load(Ordering::Acquire));
    assert_eq!(next.await, None);

    assert!(!app.close_now().await.failed());

    Ok(())
}

#[tokio::test]
async fn idle_job_failure() -> ErTest {
    struct WriteFailure(usize);

    let (actor, app) = thread_actor(0usize, 1).await;
    let (_input, mut output) = latest_value::latest(&actor);
    let job = actor.spawn(
        async { Err::<(), _>((WriteFailure(7), String::new())) },
        AktorJob::FinishBeforeEnd,
    );

    let (AktorJobError::Application(application), _) = er_assert_err!(job.await) else {
        panic!("missing job failure");
    };
    assert_eq!(application.0, 7);
    assert!(output.next().now_or_never().is_none());

    assert!(app.close_now().await.failed());

    Ok(())
}

#[aktor(latest)]
async fn latest_value(state: &usize, input: usize) -> usize {
    *state + input
}

#[tokio::test]
async fn replacement_drop() -> ErTest {
    use aktor::latest::{SendLatest, Session};

    struct Output(usize);
    impl Drop for Output {
        fn drop(&mut self) {
            if self.0 == 1 {
                panic!("unread output dropped");
            }
        }
    }

    let (handle, app) = thread_actor(0usize, 1).await;
    let (input, mut output) = (&handle).session(
        aktor::operation::Operation {
            name: "replacement",
            caller: std::panic::Location::caller(),
        },
        async |_: &mut usize, input: usize| Output(input),
    );

    input.send(1);
    latest_value(&handle, 0).await;
    assert!(std::panic::catch_unwind(AssertUnwindSafe(|| input.send(2))).is_err());
    assert_eq!(output.next().await.er_test()?.0, 2);

    assert!(!app.close_now().await.failed());

    Ok(())
}

#[cfg(feature = "local")]
#[tokio::test]
async fn local_replacement_drop() -> ErTest {
    use aktor::latest::{SendLatest, Session};

    struct Output(usize);
    impl Drop for Output {
        fn drop(&mut self) {
            if self.0 == 1 {
                panic!("unread output dropped");
            }
        }
    }

    let executor = tokio::task::LocalSet::new();
    executor
        .run_until(async {
            let (app, _) = aktor_start(AktorSetup {
                actors: AktorNew {
                    name: "replacement".into(),
                    kind: AktorKind::TokioLocal {
                        executor: &executor,
                    },
                    start: AktorStart::Ready(async || 0usize),
                    end: (),
                    hooks: AktorHooks::NONE,
                    capacity: 1,
                },
                on_close: |_| {},
                grace: aktor::AktorGrace {
                    duration: Duration::from_secs(1),
                    process: aktor::AktorProcess::KeepRunning,
                },
            })
            .await
            .er_test()?;
            let (input, mut output) = (&*app).session(
                aktor::operation::Operation {
                    name: "replacement",
                    caller: std::panic::Location::caller(),
                },
                async |_: &mut usize, input: usize| Output(input),
            );

            input.send(1);
            latest_value(&*app, 0).await;
            assert!(std::panic::catch_unwind(AssertUnwindSafe(|| input.send(2))).is_err());

            let value = tokio::time::timeout(Duration::from_millis(500), output.next())
                .await
                .expect("new input stranded")
                .er_test()?;

            assert_eq!(value.0, 2);
            app.close_now().await;
            ErTest::Ok(())
        })
        .await
}

#[cfg(feature = "embassy_cross_core")]
#[tokio::test]
async fn cross_core_publication() -> ErTest {
    use aktor::latest::Session;
    use core::{
        pin::Pin,
        task::{Context, Poll, Waker},
    };
    use std::sync::{Arc, atomic::Ordering};
    struct Output(u32);
    impl Drop for Output {
        fn drop(&mut self) {
            if self.0 == 1 {
                panic!("old output died");
            }
        }
    }

    let (handle, owner) = aktor::cross_core::channel::<()>(1).unwrap();
    let mut running = Box::pin(owner.run_with(async || Ok(()), async |_| Ok(())));
    let wake = Arc::new(crate::support::CountWake::default());
    let waker = Waker::from(wake.clone());
    let mut cx = Context::from_waker(&waker);

    assert!(running.as_mut().poll(&mut cx).is_pending());

    let (input, mut output) = Session::session(
        &handle,
        operation::Operation {
            name: "publication",
            caller: std::panic::Location::caller(),
        },
        async |_: &mut (), value: u32| Output(value),
    );

    input.send(1);
    assert!(running.as_mut().poll(&mut cx).is_pending());
    assert!(running.as_mut().poll(&mut cx).is_pending());
    wake.0.store(0, Ordering::SeqCst);
    assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| input.send(2))).is_err());
    assert!(
        wake.0.load(Ordering::SeqCst) > 0,
        "committed latest job lost its owner wake"
    );
    assert!(running.as_mut().poll(&mut cx).is_pending());

    let value = match futures_util::Stream::poll_next(Pin::new(&mut output), &mut cx) {
        Poll::Ready(Some(value)) => value,
        _ => panic!("replacement did not execute"),
    };

    assert_eq!(value.er_test()?.0, 2);

    let completion = handle.shutdown();

    running.await.er_test()?;
    completion.await.er_test()?;
    drop(input);

    Ok(())
}

#[aktor(latest)]
async fn reading(value: &u32) -> Result<u32, &'static str> {
    Ok(*value)
}

#[tokio::test]
async fn sibling_latest() -> ErTest {
    let app = support::runner_app().await;
    let (runner, (_, leaked)) = aktor_run(
        &app,
        AktorRunnerSetup {
            actors: (
                support::thread_actor(42_u32, 1),
                AktorNew {
                    name: "subscriber".into(),
                    kind: AktorKind::TokioThread(AktorStuck::Leave),
                    start: AktorStart::Opened(async |source: Aktor<u32>| {
                        let (_updates, mut results) = reading(&source).latest();
                        let value = results.next().await.unwrap().unwrap();
                        (value, source)
                    }),
                    end: (),
                    hooks: AktorHooks::NONE,
                    capacity: 1,
                },
            ),
            on_close: |_| {},
            grace: Duration::from_secs(1),
        },
    )
    .await
    .er_test()?;

    assert_eq!(reading(&runner.1).await, Ok(Ok(42)));
    runner.close_now().await.into_result().er_test()?;

    let error = tokio::time::timeout(
        Duration::from_secs(1),
        AssertUnwindSafe(reading(&leaked).into_future()).catch_unwind(),
    )
    .await?
    .unwrap_err();
    let message = error.downcast::<String>().unwrap();
    assert!(
        message
            .contains(r#"Cannot call "test". Sibling handles only live as long as their runner"#)
    );

    app.close_now().await.into_result().er_test()
}

#[tokio::test]
async fn sibling_call_from_cut_job() -> ErTest {
    let app = support::runner_app().await;
    let (enter, entered) = tokio::sync::oneshot::channel();
    let (release, released) = std::sync::mpsc::channel();
    let (observed, polled) = tokio::sync::oneshot::channel();
    let (finished, dropped) = tokio::sync::oneshot::channel();
    let (runner, _) = aktor_run(
        &app,
        AktorRunnerSetup {
            actors: (
                support::thread_actor(42_u32, 1),
                AktorNew {
                    name: "subscriber".into(),
                    kind: AktorKind::TokioThread(AktorStuck::Leave),
                    start: AktorStart::Ready(async move |source: Aktor<u32>| {
                        aktor_spawn_local(
                            async move {
                                enter.send(()).unwrap();
                                released.recv().unwrap();

                                let mut call = core::pin::pin!(reading(&source).into_future());
                                let mut observed = Some(observed);
                                core::future::poll_fn(|cx| {
                                    let result = call.as_mut().poll(cx);
                                    if let Some(observed) = observed.take() {
                                        observed.send(result.is_pending()).unwrap();
                                    }
                                    result.map(|_| ())
                                })
                                .await;
                                finished.send(()).unwrap();
                            },
                            AktorJob::FinishBeforeEnd,
                        );
                    }),
                    end: (),
                    hooks: AktorHooks::NONE,
                    capacity: 1,
                },
            ),
            on_close: |_| {},
            grace: Duration::from_millis(100),
        },
    )
    .await
    .er_test()?;

    tokio::time::timeout(Duration::from_secs(2), entered).await??;
    runner.close_now().await;

    release.send(()).unwrap();
    assert!(tokio::time::timeout(Duration::from_secs(2), polled).await??);
    tokio::time::timeout(Duration::from_secs(2), dropped)
        .await?
        .unwrap_err();

    app.close_now().await;
    Ok(())
}

#[tokio::test]
async fn runner_latest_ends() -> ErTest {
    let app = support::runner_app().await;
    let (runner, _) = aktor_run(
        &app,
        AktorRunnerSetup {
            actors: support::thread_actor(42_u32, 1),
            on_close: |_| {},
            grace: Duration::from_secs(1),
        },
    )
    .await
    .er_test()?;

    let (updates, results) = reading::latest(&runner);
    let mut results: aktor::message::LatestResults<
        Result<Result<u32, &'static str>, AktorRunnerEnded>,
    > = results;
    updates.send();
    assert_eq!(results.next().await, Some(Ok(Ok(42))));

    let handle = (*runner).clone();
    let (last_update, mut last_result) = reading::latest(&handle);
    last_update.send();
    drop(last_update);
    assert_eq!(last_result.next().await, Some(Ok(Ok(42))));

    runner.close_now().await.into_result().er_test()?;
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(1), last_result.next()).await?,
        None,
    );

    assert_eq!(
        tokio::time::timeout(Duration::from_secs(1), results.next()).await?,
        Some(Err(AktorRunnerEnded)),
    );
    assert_eq!(results.next().await, None);

    app.close_now().await.into_result().er_test()
}

struct BlockedSource {
    entered: Option<tokio::sync::oneshot::Sender<()>>,
    release: std::sync::mpsc::Receiver<()>,
}

#[aktor]
async fn block(source: &mut BlockedSource) {
    source.entered.take().unwrap().send(()).unwrap();
    source.release.recv().unwrap();
}

#[aktor(latest)]
async fn value(_: &BlockedSource) -> u32 {
    42
}

#[tokio::test]
async fn abandoned_member_settles() -> ErTest {
    let app = support::runner_app().await;
    let (enter, entered) = tokio::sync::oneshot::channel();
    let (release, release_call) = std::sync::mpsc::channel();
    let (release_end, ending) = std::sync::mpsc::channel();
    let (runner, (_, source)) = aktor_run(
        &app,
        AktorRunnerSetup {
            actors: (
                AktorNew {
                    name: "source".into(),
                    kind: AktorKind::TokioThread(AktorStuck::Leave),
                    start: AktorStart::Ready(async move || BlockedSource {
                        entered: Some(enter),
                        release: release_call,
                    }),
                    end: (),
                    hooks: AktorHooks::NONE,
                    capacity: 1,
                },
                AktorNew {
                    name: "subscriber".into(),
                    kind: AktorKind::TokioThread(AktorStuck::Leave),
                    start: AktorStart::Opened(async |source: Aktor<BlockedSource>| ((), source)),
                    end: move |()| ending.recv().unwrap(),
                    hooks: AktorHooks::NONE,
                    capacity: 1,
                },
            ),
            on_close: |_| {},
            grace: Duration::from_millis(75),
        },
    )
    .await
    .er_test()?;

    let active = block(&runner.0).send().await;
    tokio::time::timeout(Duration::from_secs(1), entered).await??;
    let queued = value(&runner.0).send().await;
    let (update, mut abandoned) = value::latest(&runner.0);
    update.send();
    drop(update);

    let queued_job = source.spawn(core::future::ready(()), AktorJob::DropAtStop);
    let mut waiting = core::pin::pin!(value(&runner.0).into_future());
    assert!(waiting.as_mut().now_or_never().is_none());

    let (_sender, mut results) = value::latest(&source);
    let mut result = core::pin::pin!(AssertUnwindSafe(results.next()).catch_unwind());
    assert!(result.as_mut().now_or_never().is_none());

    runner.close_now();
    let outcomes = tokio::time::timeout(Duration::from_secs(2), async {
        tokio::join!(active, queued, waiting, result)
    })
    .await?;
    assert_eq!(
        (outcomes.0, outcomes.1, outcomes.2),
        (
            Err(AktorRunnerEnded),
            Err(AktorRunnerEnded),
            Err(AktorRunnerEnded),
        )
    );
    assert!(outcomes.3.is_err());
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(1), abandoned.next()).await?,
        Some(Err(AktorRunnerEnded)),
    );

    let error = tokio::time::timeout(Duration::from_secs(1), queued_job)
        .await?
        .unwrap_err();
    assert_eq!(error.0, AktorJobError::Unfinished);

    let receipt = source.spawn(core::future::ready(()), AktorJob::DropAtStop);
    let error = tokio::time::timeout(Duration::from_secs(1), receipt)
        .await?
        .unwrap_err();
    assert_eq!(error.0, AktorJobError::Unfinished);
    release.send(()).unwrap();
    release_end.send(()).unwrap();

    app.close_now().await.into_result().er_test()
}
