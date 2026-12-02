use crate::{AktorHooks, AktorKind, AktorNew, AktorStuck, executor::FAIL_SPAWN};
use er::*;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

struct Reset;
impl Drop for Reset {
    fn drop(&mut self) {
        FAIL_SPAWN.with(|setting| setting.set(None));
    }
}

#[tokio::test]
async fn observer_failure() -> ErTest {
    let _reset = Reset;

    FAIL_SPAWN.with(|setting| setting.set(Some("aktor observer")));

    let started = crate::aktor_start(crate::AktorSetup {
        actors: AktorNew {
            name: "cannot observe".into(),
            kind: AktorKind::TokioThread(AktorStuck::Kill),
            start: crate::AktorStart::Ready(async || ()),
            end: (),
            hooks: AktorHooks::NONE,
            capacity: 32,
        },
        on_close: |_| {},
        grace: crate::AktorGrace {
            duration: core::time::Duration::from_secs(1),
            stuck: crate::AktorGroupStuck::KeepRunning,
        },
    });
    let (error, _) = started.await.err().unwrap();

    assert!(matches!(error, crate::AktorStartError::Failed));

    Ok(())
}

#[tokio::test]
async fn thread_failure() -> ErTest {
    let parent = crate::aktor_start(crate::AktorSetup {
        actors: (),
        grace: crate::AktorGrace {
            duration: std::time::Duration::from_secs(1),
            stuck: crate::AktorGroupStuck::KeepRunning,
        },
        on_close: |_| {},
    })
    .await
    .unwrap()
    .0;
    let cleaned = Arc::new(AtomicUsize::new(0));
    let count = cleaned.clone();
    let (group, _) = crate::aktor_run(
        &parent,
        crate::AktorRunnerSetup {
            actors: crate::AktorNew {
                name: "already started".into(),
                kind: AktorKind::TokioThread(crate::AktorStuck::Leave),
                start: crate::AktorStart::Ready(async || ()),
                end: async move |_: ()| {
                    count.fetch_add(1, Ordering::SeqCst);
                },
                hooks: AktorHooks::NONE,
                capacity: 32,
            },
            grace: core::time::Duration::from_secs(1),
            on_close: |_| {},
        },
    )
    .await
    .unwrap();
    let parent = crate::aktor_start(crate::AktorSetup {
        actors: (),
        grace: crate::AktorGrace {
            duration: std::time::Duration::from_secs(1),
            stuck: crate::AktorGroupStuck::KeepRunning,
        },
        on_close: |_| {},
    })
    .await
    .unwrap()
    .0;
    let _reset = Reset;

    FAIL_SPAWN.with(|setting| setting.set(Some("aktor owner")));

    let attempt = crate::aktor_run(
        &parent,
        crate::AktorRunnerSetup {
            actors: crate::AktorNew {
                name: "cannot create thread".into(),
                kind: AktorKind::TokioThread(crate::AktorStuck::Leave),
                start: crate::AktorStart::Try(async || -> Result<(), ((), String)> {
                    panic!("setup ran after thread creation failed")
                }),
                end: (),
                hooks: AktorHooks::NONE,
                capacity: 32,
            },
            grace: core::time::Duration::from_secs(1),
            on_close: |_| {},
        },
    );
    let (error, _) = attempt.await.err().unwrap();

    assert!(matches!(error, crate::AktorStartError::Failed));
    assert_eq!(cleaned.load(Ordering::SeqCst), 0);
    group.close_now();
    group.wait_until_closed().await;
    assert_eq!(cleaned.load(Ordering::SeqCst), 1);

    Ok(())
}
