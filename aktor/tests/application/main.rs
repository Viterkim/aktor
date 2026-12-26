#![cfg(not(target_family = "wasm"))]

use er::*;
#[cfg(feature = "macros")]
mod calls;

use aktor::*;
use std::time::Duration;

#[path = "../support/mod.rs"]
pub mod support;

async fn start<S>(actor: impl AktorDefinition<Aktor<S>>) -> AktorMain<Aktor<S>> {
    aktor_main(AktorMainSetup {
        start: async |app| app.start(actor, ()).await,
        on_failure: Box::new(|(_, report)| eprintln!("{report}")),
        on_close: Box::new(|_| {}),
        grace: Duration::from_secs(5),
        process: AktorProcess::KeepRunning,
    })
    .await
    .unwrap()
}

#[test]
fn closed_runtime() -> ErTest {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .er_test()?;
    let started = runtime.block_on(start(support::thread_actor((), 1)));
    drop(runtime);

    let (sent, received) = std::sync::mpsc::channel();
    started.spawn(
        async move { sent.send(()).unwrap() },
        AktorAtStop::MustFinish,
    );
    received.recv_timeout(Duration::from_secs(2)).er_test()?;

    aktor_block_on(started.close_now()).er_test()?;

    Ok(())
}
