use aktor::*;
use std::time::Duration;

async fn start() {
    let database = AktorNew {
        name: "database".into(),
        kind: AktorKind::TokioThread {
            stuck: AktorStuck::Cancel,
        },
        start: AktorStart::Ready(async || 0_u32),
        end: (),
    };
    drop(
        aktor_main(AktorMainSetup {
            start: database,
            on_failure: Box::new(|(_, report)| eprintln!("{report}")),
            on_close: Box::new(|_| {}),
            grace: Duration::from_secs(1),
            process: AktorProcess::KeepRunning,
        })
        .await,
    );
}
