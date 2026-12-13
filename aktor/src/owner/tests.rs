use crate::{AktorJob, AktorKind, AktorNew, AktorStuck, executor::FAIL_SPAWN};
use er::*;

struct Reset;
impl Drop for Reset {
    fn drop(&mut self) {
        FAIL_SPAWN.with(|setting| setting.set(None));
    }
}

#[tokio::test]
async fn observer_failure() -> ErTest {
    let _reset = Reset;

    FAIL_SPAWN.with(|setting| setting.set(Some("aktor observer")));

    let started = crate::aktor_start(crate::AktorSetup {
        actors: AktorNew {
            name: "cannot observe".into(),
            kind: AktorKind::TokioThread(AktorStuck::Kill),
            start: crate::AktorStart::Ready(async || ()),
            end: (),
        },
        on_close: |_| {},
        grace: crate::AktorGrace {
            duration: core::time::Duration::from_secs(1),
            process: crate::AktorProcess::KeepRunning,
        },
    });
    let (_, report) = er_assert_err!(started.await);

    assert!(report.contains("injected scheduling failure"), "{report}");

    Ok(())
}

#[tokio::test]
async fn thread_failure() -> ErTest {
    let parent = crate::aktor_start(crate::AktorSetup {
        actors: (),
        grace: crate::AktorGrace {
            duration: std::time::Duration::from_secs(1),
            process: crate::AktorProcess::KeepRunning,
        },
        on_close: |_| {},
    })
    .await
    .unwrap()
    .0;

    let (sibling, _) = crate::aktor_run(
        &parent,
        crate::AktorRunnerSetup {
            actors: crate::AktorNew {
                name: "already started".into(),
                kind: AktorKind::TokioThread(crate::AktorStuck::Leave),
                start: crate::AktorStart::Ready(async || ()),
                end: (),
            },
            grace: core::time::Duration::from_secs(1),
            on_close: |_| {},
        },
    )
    .await
    .unwrap();

    let _reset = Reset;

    FAIL_SPAWN.with(|setting| setting.set(Some("aktor owner")));

    let attempt = crate::aktor_run(
        &parent,
        crate::AktorRunnerSetup {
            actors: crate::AktorNew {
                name: "cannot create thread".into(),
                kind: AktorKind::TokioThread(crate::AktorStuck::Leave),
                start: crate::AktorStart::Ready(async || ()),
                end: (),
            },
            grace: core::time::Duration::from_secs(1),
            on_close: |_| {},
        },
    );
    let (_, report) = er_assert_err!(attempt.await);
    assert!(report.contains("injected owner thread failure"), "{report}");

    sibling
        .spawn(async {}, AktorJob::DropAtStop)
        .await
        .er_test()?;

    parent.close_now().await;

    Ok(())
}
