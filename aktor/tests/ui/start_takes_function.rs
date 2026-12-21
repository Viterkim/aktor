use aktor::*;
use std::time::Duration;

async fn start() {
    let database = AktorNew {
        name: "database".into(),
        kind: AktorKind::TokioThread(AktorStuck::Kill),
        start: AktorStart::Ready(async || 0_u32),
        end: (),
    };
    drop(
        aktor_main(AktorMainSetup {
            start: database,
            on_close: |_| {},
            grace: AktorGrace {
                duration: Duration::from_secs(1),
                process: AktorProcess::KeepRunning,
            },
        })
        .await,
    );
}
