#![cfg(feature = "testing")]
use super::*;
use er::*;
use std::time::Duration;
use tokio::time::timeout;

#[tokio::test]
async fn deadlines() -> ErTest {
    let (actor, app) = thread_actor(Vec::new(), 1).await;
    let release = hold(&actor).await;
    let mut reply = call(&actor, async |state| {
        state.push("accepted");
        state.len()
    })
    .send()
    .await;

    assert!(timeout(Duration::from_millis(1), &mut reply).await.is_err());
    assert!(
        timeout(
            Duration::from_millis(1),
            call(&actor, async |s| s.push("unsent")).send()
        )
        .await
        .is_err()
    );

    release.send(()).er_test()?;
    assert_eq!(call(&actor, async |s| s.clone()).await, vec!["accepted"]);
    assert_eq!(reply.await, 1);

    app.close_now();
    assert!(!app.wait_until_closed().await.failed());

    Ok(())
}

#[tokio::test(start_paused = true)]
async fn shutdown_deadline() -> ErTest {
    let (actor, group) = thread_actor((), 1).await;
    let (release, released) = tokio::sync::oneshot::channel();
    let mut reply = call(&actor, async move |_| released.await.unwrap())
        .send()
        .await;

    let started = tokio::time::Instant::now();
    let mut waiting = Box::pin(reply.timeout(Duration::from_secs(1)));
    assert!(poll(waiting.as_mut()).is_pending());

    tokio::time::advance(Duration::from_millis(500)).await;
    group.close_now();
    er_assert_err!(timeout(Duration::from_secs(1), waiting).await.er_test()?);

    assert_eq!(started.elapsed(), Duration::from_secs(1));

    release.send(()).er_test()?;
    reply.await;
    group.close_now();
    assert!(!group.wait_until_closed().await.failed());

    Ok(())
}
