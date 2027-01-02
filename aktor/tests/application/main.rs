#![cfg(not(target_family = "wasm"))]

#[cfg(feature = "macros")]
mod calls;
#[path = "../support/mod.rs"]
pub mod support;

use aktor::*;
use er::*;
use std::time::Duration;
use support::start;

#[test]
fn closed_runtime() -> ErTest {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .er_test()?;
    let (actor, app) = runtime
        .block_on(start(support::thread_definition((), 1)))
        .er_test()?;
    drop(runtime);

    let (sent, received) = std::sync::mpsc::channel();
    actor.spawn(
        async move { sent.send(()).unwrap() },
        AktorAtStop::MustFinish,
    );
    received.recv_timeout(Duration::from_secs(2)).er_test()?;

    aktor_block_on(app.close_now()).er_test()?;

    Ok(())
}
