use aktor::*;
use core::time::Duration;

struct Database;
struct Audio;

#[aktor(crate = aktor, role = Database)]
async fn read(state: &usize) -> usize {
    *state
}

async fn queued() {
    let (actors, _) = aktor_start(AktorSetup {
        actors: aktor::AktorRole {
            role: Audio,
            actor: AktorNew {
                name: "audio".into(),
                kind: AktorKind::TokioThread(AktorStuck::Kill),
                start: AktorStart::Ready(async || 0_usize),
                end: (),
                hooks: AktorHooks::NONE,
                capacity: 32,
            },
        },
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(5),
            stuck: AktorGroupStuck::KeepRunning,
        },
    })
    .await
    .unwrap();

    let audio = actors.clone();
    let _request = read(&audio);
}
