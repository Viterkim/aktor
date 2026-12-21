pub mod get;
pub mod post;

use aktor::*;
use er::*;
use std::time::Duration;

#[derive(Default)]
pub struct Database {
    pub rows: Vec<String>,
}

#[tokio::test]
async fn modules() -> ErTest {
    let mut local = Database::default();

    assert_eq!(post::row(&mut local, "local".into()).await, 0);

    let started = aktor_main(AktorMainSetup {
        start: async |app| {
            app.start(
                AktorNew {
                    name: "database".into(),
                    kind: AktorKind::TokioThread(AktorStuck::Kill),
                    start: AktorStart::Ready(async || Database::default()),
                    end: (),
                },
                (),
            )
            .await
        },
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(5),
            process: AktorProcess::KeepRunning,
        },
    })
    .await
    .er_test()?;
    let id = post::row(&started, "BingoManden".into()).await;

    assert_eq!(get::row(&started, id).await.as_deref(), Some("BingoManden"));

    started.close_now().await.into_result().er_test()?;
    Ok(())
}
