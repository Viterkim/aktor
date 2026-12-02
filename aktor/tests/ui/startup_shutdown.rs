use aktor::*;
use core::time::Duration;

fn missing_on_close() {
    let _startup = aktor_start(AktorSetup {
        actors: AktorNew {
            name: "counter".into(),
            kind: AktorKind::TokioThread(AktorStuck::Kill),
            start: AktorStart::Ready(async || 0_u32),
            end: (),
            hooks: AktorHooks::NONE,
            capacity: 32,
        },
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(5),
            stuck: AktorGroupStuck::KeepRunning,
        },
    });
}
