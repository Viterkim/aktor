#![cfg(all(feature = "tokio", not(target_family = "wasm")))]
use er::*;
#[test]
fn group_work_from_sync_code() -> ErTest {
    let started = aktor::aktor_start(aktor::AktorSetup {
        actors: aktor::AktorNew {
            name: "sync".into(),
            kind: aktor::AktorKind::TokioThread(aktor::AktorStuck::Kill),
            start: aktor::AktorStart::Ready(async || ()),
            end: (),
            hooks: aktor::AktorHooks::NONE,
            capacity: 1,
        },
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: std::time::Duration::from_secs(1),
            stuck: aktor::AktorGroupStuck::KeepRunning,
        },
    });
    let (started, _) = aktor::executor::block_on(started).er_test()?;
    let (sent, ran) = std::sync::mpsc::channel();
    started.spawn(
        async move {
            sent.send(()).unwrap();
        },
        aktor::AktorJob::FinishBeforeEnd,
    );
    ran.recv_timeout(std::time::Duration::from_secs(1))
        .er_test()?;

    started.close_now();
    assert!(!aktor::executor::block_on(started.wait_until_closed()).failed());
    Ok(())
}
