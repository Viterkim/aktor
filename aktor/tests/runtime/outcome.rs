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
async fn settle_before_cleanup() -> ErTest {
    for force in [false, true] {
        let dropped = Arc::new(AtomicUsize::new(0));
        let count = dropped.clone();
        let (end, cleaned) = oneshot::channel();
        let actors = aktor_start(AktorSetup {
            actors: AktorNew {
                name: "settlement".into(),
                kind: AktorKind::TokioThread(AktorStuck::Kill),
                start: aktor::AktorStart::Ready(async || ()),
                end: move |_| end.send(count.load(Ordering::SeqCst)).unwrap(),
                hooks: AktorHooks::NONE,
                capacity: 2,
            },
            on_close: |_| {},
            grace: aktor::AktorGrace {
                duration: Duration::from_millis(100),
                process: aktor::AktorProcess::KeepRunning,
            },
        });
        let (actors, _) = actors.await.er_test()?;

        let (entered, entering) = oneshot::channel();
        let (release, released) = oneshot::channel();
        call(&actors, async move |_| {
            entered.send(()).unwrap();
            released.await.unwrap();
            panic!("operation failed");
        })
        .cast()
        .await;
        entering.await.er_test()?;

        let first = Notice(dropped.clone(), true);
        call(&actors, async move |_| drop(first)).cast().await;
        let second = Notice(dropped, false);
        let mut discarded = call(&actors, async move |_| drop(second)).send().await;

        if force {
            actors.close_now();
        } else {
            release.send(()).er_test()?;
        }

        let report = actors.wait_until_closed().await;
        assert!(report.failed(), "{report}");

        if force {
            assert!(cleaned.await.is_err());
        } else {
            assert_eq!(cleaned.await.er_test()?, 2);
        }

        assert!(matches!(
            discarded.timeout(Duration::from_millis(10)).await,
            Err(AktorTimeoutError { .. })
        ));
    }

    Ok(())
}
