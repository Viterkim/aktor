#![cfg(feature = "testing")]
use super::*;
use er::*;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use tokio::sync::oneshot;

struct Notice(Arc<AtomicUsize>, bool);
impl Drop for Notice {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);

        if self.1 {
            panic!("queued destructor");
        }
    }
}

#[tokio::test]
async fn queued_inputs_drop_before_end() -> ErTest {
    let dropped = Arc::new(AtomicUsize::new(0));
    let count = dropped.clone();
    let (end, cleaned) = oneshot::channel();
    let actor = AktorNew {
        name: "settlement".into(),
        kind: AktorKind::TokioThread,
        start: aktor::AktorStart::Ready(async || ()),
        end: move |_| end.send(count.load(Ordering::SeqCst)).unwrap(),
    };

    let (actor, app) = support::start(actor).await.er_test()?;

    let (entered, running) = oneshot::channel();
    let (release, released) = oneshot::channel();
    drop(
        call(&actor, async move |_| {
            entered.send(()).unwrap();
            released.await.unwrap();
            panic!("operation failed");
        })
        .push(),
    );
    running.await.er_test()?;

    let first = Notice(dropped.clone(), true);
    drop(call(&actor, async move |_| drop(first)).push());
    let second = Notice(dropped, false);
    drop(call(&actor, async move |_| drop(second)).push());

    release.send(()).er_test()?;
    app.wait_until_closed().await;
    assert_eq!(cleaned.await.er_test()?, 2);

    Ok(())
}
