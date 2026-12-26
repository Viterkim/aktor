use super::*;
use er::*;
use std::time::Duration;

#[cfg(feature = "local")]
#[tokio::test]
async fn local_dead_wait() -> ErTest {
    use std::{cell::Cell, rc::Rc, sync::Arc};
    use tokio::sync::Notify;

    let executor = tokio::task::LocalSet::new();

    for job in [false, true] {
        executor
            .run_until(async {
                let ended = Rc::new(Cell::new(false));
                let ending = ended.clone();
                let gone = Arc::new(Notify::new());
                let going = gone.clone();
                let caller = AktorNew {
                    name: "caller".into(),
                    kind: AktorKind::TokioLocal {
                        stuck: aktor::AktorStuck::Cancel,
                        executor: &executor,
                    },
                    start: aktor::AktorStart::Ready(async || ()),
                    end: move |()| ending.set(true),
                };
                let dependency = AktorNew {
                    name: "dependency".into(),
                    kind: AktorKind::TokioLocal {
                        stuck: aktor::AktorStuck::Cancel,
                        executor: &executor,
                    },
                    start: aktor::AktorStart::Ready(async || ()),
                    end: move |()| going.notify_one(),
                };

                let app = aktor_main(main_setup(Duration::from_secs(30), async |app| {
                    let caller = app.start(caller, ()).await;
                    let dependency = app.start(dependency, ()).await;

                    (caller, dependency)
                }))
                .await
                .er_test()?;

                let dependency = app.1.clone();
                let dead = async move { local_call(&dependency, async |_| {}).await };
                let release = Arc::new(Notify::new());
                let released = release.clone();

                let waiting = if job {
                    let job = app.0.spawn(
                        async move {
                            aktor_stopping().stopped().await;
                            dead.await;
                        },
                        AktorAtStop::MustFinish,
                    );
                    drop(job);
                    None
                } else {
                    let call = local_call(&app.0, async move |_| {
                        released.notified().await;
                        dead.await;
                    });
                    Some(call.push())
                };

                let closing = app.close_now();
                tokio::time::timeout(Duration::from_secs(5), gone.notified())
                    .await
                    .er_test()?;
                release.notify_one();

                let closed = tokio::time::timeout(Duration::from_secs(5), closing).await;
                drop(closed.er_test()?);
                assert!(ended.get());
                drop(waiting);

                ErTest::Ok(())
            })
            .await?;
    }

    Ok(())
}

#[cfg(feature = "testing")]
fn stays_pending(future: impl core::future::Future) {
    use std::sync::Arc;
    use std::task::{Context, Wake, Waker};

    struct Closed;
    impl Wake for Closed {
        fn wake(self: Arc<Self>) {
            panic!("closed call scheduled another poll");
        }
    }

    let owner = Arc::new(Closed);
    let waker = Waker::from(owner.clone());
    let mut future = core::pin::pin!(future);
    assert!(
        future
            .as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    drop(waker);
    assert_eq!(Arc::strong_count(&owner), 1);
}

#[cfg(feature = "testing")]
#[tokio::test]
async fn owner_failure() -> ErTest {
    let (actor, app) = thread_actor((), 1).await;

    let reply = call(&actor, async |_| -> () { panic!("operation failed") }).push();
    app.wait_until_closed().await;

    stays_pending(reply);
    stays_pending(call(&actor, async |_| ()));

    Ok(())
}

#[cfg(feature = "testing")]
#[tokio::test]
async fn stranded_turn() -> ErTest {
    let (ended, saved) = tokio::sync::oneshot::channel();
    let writer = AktorNew {
        name: "writer".into(),
        kind: AktorKind::TokioThread {
            stuck: AktorStuck::Leave,
        },
        start: AktorStart::Ready(async || 0),
        end: move |state| ended.send(state).unwrap(),
    };
    let dependency = support::thread_actor((), 1);
    let app = aktor_main(main_setup(Duration::from_secs(5), async |app| {
        let writer = app.start(writer, ()).await;
        let dependency = app.start(dependency, ()).await;

        (writer, dependency)
    }))
    .await
    .er_test()?;

    let dependency = app.1.clone();
    drop(
        call(&app.0, async move |state| {
            *state = 85;
            let mut calls = futures_util::stream::FuturesUnordered::new();
            calls.push(call(&dependency, async |_| panic!("database crashed")));
            futures_util::StreamExt::next(&mut calls).await;
        })
        .push(),
    );

    let closed = tokio::time::timeout(Duration::from_secs(2), app.closed()).await?;
    let text = closed.unwrap_err().1;
    assert_eq!(saved.await?, 85);
    assert!(
        text.contains("call stopped because its dependency closed"),
        "{text}"
    );
    Ok(())
}

#[cfg(feature = "testing")]
#[tokio::test]
async fn discarded_wait() -> ErTest {
    let (dead, dependency) = thread_actor((), 1).await;
    let mut retained = call(&dead, async |_| panic!("dead dependency")).push();
    assert!(dependency.closed().await.is_err());
    let (actor, app) = thread_actor((), 1).await;
    let (moved_on, ready) = tokio::sync::oneshot::channel();

    let reply = call(&actor, async move |_| {
        let timeout =
            tokio::time::timeout(Duration::from_millis(10), call(&dead, async |_| ())).await;
        assert!(timeout.is_err());
        assert!(
            tokio::time::timeout(Duration::from_millis(10), &mut retained)
                .await
                .is_err()
        );
        moved_on.send(()).unwrap();
        aktor::aktor_stopping().stopped().await;
        tokio::task::yield_now().await;
        drop(retained);
        85
    })
    .push();
    ready.await?;
    let closing = app.close_now();

    assert_eq!(
        tokio::time::timeout(Duration::from_secs(1), reply).await?,
        85
    );
    closing.await.er_test()?;
    Ok(())
}
