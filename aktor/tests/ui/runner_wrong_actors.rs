use aktor::*;
use std::time::Duration;

struct Database;

async fn start(app: &impl AktorApp) {
    drop(
        aktor_run(
            app,
            AktorRunnerSetup {
                actors: ((), Database),
                on_close: |_| {},
                grace: Duration::from_secs(1),
            },
        )
        .await,
    );
}
