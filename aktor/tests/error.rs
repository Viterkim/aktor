#![cfg(all(feature = "tokio", not(target_family = "wasm")))]

use er::*;

#[test]
fn group_work_from_sync_code() -> ErTest {
    let started = aktor::aktor_main(aktor::AktorMainSetup {
        start: async |app| {
            app.start(
                aktor::AktorNew {
                    name: "sync".into(),
                    kind: aktor::AktorKind::TokioThread {
                        stuck: aktor::AktorStuck::Cancel,
                    },
                    start: aktor::AktorStart::Ready(async || ()),
                    end: (),
                },
                (),
            )
            .await
        },
        on_failure: Box::new(|(_, report)| eprintln!("{report}")),
        on_close: Box::new(|_| {}),
        grace: std::time::Duration::from_secs(5),
        process: aktor::AktorProcess::KeepRunning,
    });
    let started = aktor::aktor_block_on(started).er_test()?;

    let job = started.spawn(async {}, aktor::AktorAtStop::MustFinish);
    aktor::aktor_block_on(job).er_test()?;

    aktor::aktor_block_on(started.close_now()).er_test()?;

    Ok(())
}
