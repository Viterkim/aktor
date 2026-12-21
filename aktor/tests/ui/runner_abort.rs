use aktor::*;
use std::time::Duration;

fn start(app: &impl AktorApp) {
    drop(aktor_runner(
        app,
        AktorRunnerSetup {
            start: async |_| {},
            grace: Duration::from_secs(1),
            process: AktorProcess::End,
            on_close: |_| {},
        },
    ));
}

fn main() {}
