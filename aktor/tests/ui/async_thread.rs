use aktor::*;

fn start(app: &AktorMain, setup: AktorThreadSetup) {
    aktor_thread(app, setup, async |_| {}, |_| {});
}
