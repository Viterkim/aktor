#![cfg(feature = "macros")]

use aktor::*;
use er::*;
use std::time::Duration;

#[path = "get.rs"]
pub mod get;
#[path = "post.rs"]
pub mod post;

#[derive(Default)]
pub struct Database {
    pub rows: Vec<String>,
}

#[tokio::test]
async fn modules() -> ErTest {
    let mut local = Database::default();

    assert_eq!(post::row(&mut local, "local".into()).await, 0);

    let (started, _) = aktor_start(AktorSetup {
        actors: AktorNew {
            name: "database".into(),
            kind: AktorKind::TokioThread(AktorStuck::Kill),
            start: AktorStart::Ready(async || Database::default()),
            end: (),
            hooks: AktorHooks::NONE,
            capacity: 32,
        },
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(5),
            stuck: AktorGroupStuck::KeepRunning,
        },
    })
    .await
    .er_test()?;
    let id = post::row(&started, "BingoManden".into()).await;

    assert_eq!(get::row(&started, id).await.as_deref(), Some("BingoManden"));

    started.close_now();
    assert!(!started.wait_until_closed().await.failed());
    Ok(())
}
