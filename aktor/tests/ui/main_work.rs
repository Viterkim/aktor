use aktor::*;
use std::time::Duration;

fn main() {
    drop(aktor_start(AktorSetup {
        actors: AktorWorkNew {
            name: "finite".into(),
            kind: AktorKind::TokioThread(AktorStuck::Leave),
            work: async || (),
            job: AktorJob::DropAtStop,
        },
        grace: AktorGrace {
            duration: Duration::from_secs(1),
            process: AktorProcess::KeepRunning,
        },
        on_close: |_| {},
    }));
}
