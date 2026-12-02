use aktor::*;
use std::time::Duration;

struct Database;

async fn start() {
    drop(
        aktor_start(AktorSetup {
            actors: Database,
            on_close: |_| {},
            grace: AktorGrace {
                duration: Duration::from_secs(2),
                stuck: AktorGroupStuck::KeepRunning,
            },
        })
        .await,
    );
}
