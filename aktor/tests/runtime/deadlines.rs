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
    .push();

    assert!(timeout(Duration::from_millis(1), &mut reply).await.is_err());

    let mut queued = call(&actor, async |_| ());
    assert!(poll(&mut queued).is_pending());

    assert!(
        timeout(
            Duration::from_millis(1),
            call(&actor, async |s| s.push("unsent"))
        )
        .await
        .is_err()
    );

    release.send(()).er_test()?;
    assert_eq!(call(&actor, async |s| s.clone()).await, vec!["accepted"]);
    assert_eq!(reply.await, 1);

    app.close_now().await.into_result().er_test()?;

    Ok(())
}
