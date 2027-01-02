use aktor::*;

fn start(app: &AktorApp, setup: AktorThreadSetup) {
    aktor_thread(app, setup, async |_| {}, |_| {});
}
