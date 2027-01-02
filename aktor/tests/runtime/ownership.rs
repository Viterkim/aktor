use super::*;

#[cfg(feature = "testing")]
mod native {
    use super::*;
    use er::*;
    use std::{
        pin::Pin,
        sync::{Arc, atomic::Ordering},
        task::{Context, Waker},
    };

    #[tokio::test]
    async fn cancel_waiting_call() -> ErTest {
        let (actor, app) = thread_actor(Vec::new(), 1).await;
        let release = hold(&actor).await;
        let mut first = call(&actor, async |rows| rows.push("first"));
        assert!(poll(&mut first).is_pending());

        let mut cancelled = call(&actor, async |rows| rows.push("canceled"));
        assert!(poll(&mut cancelled).is_pending());
        drop(cancelled);

        release.send(()).er_test()?;
        first.await;
        assert_eq!(call(&actor, async |rows| rows.clone()).await, vec!["first"]);

        app.close_now().await.er_test()?;

        Ok(())
    }

    #[tokio::test]
    async fn cancel_queued_call() -> ErTest {
        let (actor, app) = thread_actor(Vec::new(), 1).await;
        let release = hold(&actor).await;

        let mut cancelled = call(&actor, async |rows| rows.push("awaited"));
        assert!(poll(&mut cancelled).is_pending());
        drop(cancelled);
        drop(call(&actor, async |rows| rows.push("pushed")).push());

        release.send(()).er_test()?;
        assert_eq!(
            call(&actor, async |rows| rows.clone()).await,
            vec!["pushed"]
        );

        app.close_now().await.er_test()?;

        Ok(())
    }

    #[tokio::test]
    async fn dropped_reply_releases_waker() -> ErTest {
        let (actor, app) = thread_actor((), 1).await;
        let release = hold(&actor).await;
        let mut reply = call(&actor, async |_| ()).push();

        let wake = Arc::new(support::CountWake::default());
        let weak = Arc::downgrade(&wake);
        let waker = Waker::from(wake);
        assert!(
            Pin::new(&mut reply)
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        drop(waker);
        drop(reply);
        assert!(weak.upgrade().is_none());

        release.send(()).er_test()?;
        app.close_now().await.er_test()?;

        Ok(())
    }

    #[tokio::test]
    async fn unread_answer() -> ErTest {
        let (actor, app) = thread_actor((), 1).await;
        let release = hold(&actor).await;
        let answer = Arc::new(());
        let kept = Arc::downgrade(&answer);

        drop(call(&actor, async move |_| answer).push());
        release.send(()).er_test()?;
        call(&actor, async |_| ()).await;
        assert!(kept.upgrade().is_none());

        app.close_now().await.er_test()?;

        Ok(())
    }

    #[tokio::test]
    async fn reply_wake() -> ErTest {
        let (actor, app) = thread_actor((), 1).await;
        let release = hold(&actor).await;
        let mut reply = call(&actor, async |_| ()).push();
        let count = Arc::new(support::CountWake::default());
        let waker = Waker::from(count.clone());

        assert!(
            Pin::new(&mut reply)
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        assert!(reply.try_take().is_none());

        release.send(()).er_test()?;
        call(&actor, async |_| ()).await;
        assert!(
            count.0.load(Ordering::Relaxed) > 0,
            "try_take replaced the reply waker"
        );

        app.close_now().await.er_test()?;

        Ok(())
    }
}

#[cfg(all(feature = "local", feature = "macros"))]
async fn local_app(
    executor: &tokio::task::LocalSet,
    state: std::rc::Rc<std::cell::Cell<u32>>,
    grace: Duration,
) -> (AktorLocal<std::rc::Rc<std::cell::Cell<u32>>>, AktorApp) {
    let actor = AktorNew {
        name: "local".into(),
        kind: AktorKind::TokioLocal { executor },
        start: AktorStart::Ready(async move || state),
        end: (),
    }
    .capacity(1);

    let app = support::test_app(grace);
    let actor = aktor_start(&app, actor).await.unwrap();

    (actor, app)
}

#[cfg(all(feature = "local", feature = "macros"))]
#[tokio::test]
async fn local_cut() {
    use std::{cell::Cell, rc::Rc};

    let executor = tokio::task::LocalSet::new();
    let state = Rc::new(Cell::new(0));
    let opening = local_app(&executor, state.clone(), Duration::from_millis(50));
    let (actor, app) = executor.run_until(opening).await;

    drop(local_values::count(&actor).push());
    drop(app.close_now().await);
    executor.await;

    assert_eq!(state.get(), 0);
}

#[cfg(all(feature = "local", feature = "macros"))]
#[tokio::test]
async fn local_waiting() {
    use local_values::add;
    use std::{cell::Cell, rc::Rc};

    let executor = tokio::task::LocalSet::new();
    executor
        .run_until(async {
            let state = Rc::new(Cell::new(0));
            let (actor, app) = local_app(&executor, state.clone(), Duration::from_secs(1)).await;

            let mut first = add(&actor, 1).into_future();
            assert!(poll(&mut first).is_pending());

            let mut abandoned = add(&actor, 100).into_future();
            assert!(poll(&mut abandoned).is_pending());
            drop(abandoned);

            let mut waiting = add(&actor, 10).into_future();
            assert!(poll(&mut waiting).is_pending());
            first.await;
            assert_eq!(waiting.await, 11);

            let mut admitted = add(&actor, 1000).into_future();
            assert!(poll(&mut admitted).is_pending());
            app.close_now().await.unwrap();
            assert_eq!(admitted.await, 1011);
        })
        .await;
}

#[cfg(all(feature = "local", feature = "macros"))]
mod local_values {
    use super::*;
    use std::{cell::Cell, rc::Rc};

    #[aktor]
    pub async fn add(state: &mut Rc<Cell<u32>>, by: u32) -> u32 {
        state.set(state.get() + by);
        state.get()
    }

    #[aktor]
    pub async fn count(state: &mut Rc<Cell<u32>>) {
        state.set(state.get() + 1);
    }
}
