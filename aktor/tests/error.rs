#![cfg(all(feature = "tokio", not(target_family = "wasm")))]

use er::*;

#[test]
fn group_work_from_sync_code() -> ErTest {
    let started = aktor::aktor_main(aktor::AktorMainSetup {
        start: async |app| {
            app.start(
                aktor::AktorNew {
                    name: "sync".into(),
                    kind: aktor::AktorKind::TokioThread(aktor::AktorStuck::Kill),
                    start: aktor::AktorStart::Ready(async || ()),
                    end: (),
                },
                (),
            )
            .await
        },
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: std::time::Duration::from_secs(5),
            process: aktor::AktorProcess::KeepRunning,
        },
    });
    let started = aktor::executor::block_on(started).er_test()?;

    let job = started.spawn(async {}, aktor::AktorJob::FinishBeforeEnd);
    aktor::executor::block_on(job).er_test()?;

    aktor::executor::block_on(started.close_now())
        .into_result()
        .er_test()?;

    Ok(())
}
