use aktor::*;
use std::time::Duration;

fn counter(name: &str) -> impl AktorDefinition<Aktor<u32>> {
    AktorNew {
        name: name.into(),
        kind: AktorKind::TokioThread(AktorStuck::Kill),
        start: AktorStart::Ready(async || 0_u32),
        end: (),
        hooks: AktorHooks::NONE,
        capacity: 1,
    }
}

async fn start() {
    drop(
        aktor_start(AktorSetup {
            actors: (
                counter("first"),
                counter("second"),
                AktorNew {
                    name: "reader".into(),
                    kind: AktorKind::TokioThread(AktorStuck::Kill),
                    start: AktorStart::Ready(async |counter: Aktor<u32>| counter),
                    end: (),
                    hooks: AktorHooks::NONE,
                    capacity: 1,
                },
            ),
            on_close: |_| {},
            grace: AktorGrace {
                duration: Duration::from_secs(1),
                stuck: AktorGroupStuck::KeepRunning,
            },
        })
        .await,
    );
}
