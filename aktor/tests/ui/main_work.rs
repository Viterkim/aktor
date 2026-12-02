use aktor::*;
use std::time::Duration;

fn main() {
    drop(aktor_start(AktorSetup {
        actors: AktorNew {
            name: "finite".into(),
            kind: AktorKind::TokioThread(AktorStuck::Leave),
            start: AktorWork::run(async |_| (), AktorJob::DropAtStop),
            end: (),
            hooks: AktorHooks::NONE,
            capacity: 1,
        },
        grace: AktorGrace {
            duration: Duration::from_secs(1),
            stuck: AktorGroupStuck::KeepRunning,
        },
        on_close: |_| {},
    }));
}
