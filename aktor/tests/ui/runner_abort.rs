use aktor::*;
use std::time::Duration;

fn start(app: &impl AktorApp) {
    drop(aktor_run(
        app,
        AktorRunnerSetup {
            actors: (),
            grace: Duration::from_secs(1),
            stuck: AktorGroupStuck::AbortProcess,
            on_close: |_| {},
        },
    ));
}

fn main() {}
