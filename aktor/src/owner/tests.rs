use crate::{
    Aktor, AktorDefinition, AktorGrace, AktorJob, AktorKind, AktorMainSetup, AktorNew,
    AktorProcess, AktorRunnerSetup, AktorStart, AktorStuck, aktor_main, aktor_runner,
    executor::FAIL_SPAWN,
};
use core::time::Duration;
use er::*;

struct Reset;
impl Drop for Reset {
    fn drop(&mut self) {
        FAIL_SPAWN.with(|setting| setting.set(None));
    }
}

const GRACE: AktorGrace = AktorGrace {
    duration: Duration::from_secs(1),
    process: AktorProcess::KeepRunning,
};

fn empty(name: &str) -> impl AktorDefinition<Aktor<()>> + use<> {
    AktorNew {
        name: name.into(),
        kind: AktorKind::TokioThread(AktorStuck::Leave),
        start: AktorStart::Ready(async || ()),
        end: (),
    }
}

#[tokio::test]
async fn observer_failure() -> ErTest {
    let _reset = Reset;

    let started = aktor_main(AktorMainSetup {
        start: async |app| {
            FAIL_SPAWN.with(|setting| setting.set(Some("aktor observer")));
            app.start(empty("cannot observe"), ()).await
        },
        on_close: |_| {},
        grace: GRACE,
    });
    let (_, report) = er_assert_err!(started.await);

    assert!(report.contains("injected scheduling failure"), "{report}");

    Ok(())
}

#[tokio::test]
async fn thread_failure() -> ErTest {
    let app = aktor_main(AktorMainSetup {
        start: async |_| {},
        on_close: |_| {},
        grace: GRACE,
    })
    .await
    .er_test()?;

    let sibling = aktor_runner(
        &app,
        AktorRunnerSetup {
            start: async |runner| runner.start(empty("already started"), ()).await,
            on_close: |_| {},
            grace: Duration::from_secs(1),
        },
    )
    .await
    .er_test()?;

    let _reset = Reset;

    let attempt = aktor_runner(
        &app,
        AktorRunnerSetup {
            start: async |runner| {
                FAIL_SPAWN.with(|setting| setting.set(Some("aktor owner")));
                runner.start(empty("cannot create thread"), ()).await
            },
            on_close: |_| {},
            grace: Duration::from_secs(1),
        },
    );
    let (_, report) = er_assert_err!(attempt.await);
    assert!(report.contains("injected owner thread failure"), "{report}");

    sibling
        .spawn(async {}, AktorJob::DropAtStop)
        .await
        .er_test()?;

    app.close_now().await;

    Ok(())
}
