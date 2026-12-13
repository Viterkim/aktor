use aktor::*;
use std::time::Duration;

async fn start() {
    drop(
        aktor_start(AktorSetup {
            actors: (
                AktorNew {
                    name: "reader".into(),
                    kind: AktorKind::TokioThread(AktorStuck::Kill),
                    start: AktorStart::Ready(async |counter: Aktor<u32>| counter),
                    end: (),
                },
                AktorNew {
                    name: "counter".into(),
                    kind: AktorKind::TokioThread(AktorStuck::Kill),
                    start: AktorStart::Ready(async || 0_u32),
                    end: (),
                },
            ),
            on_close: |_| {},
            grace: AktorGrace {
                duration: Duration::from_secs(1),
                process: AktorProcess::KeepRunning,
            },
        })
        .await,
    );
}
