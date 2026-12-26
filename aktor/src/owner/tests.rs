use crate::{
    Aktor, AktorAppSetup, AktorAtStop, AktorDefinition, AktorExecution, AktorGrace, AktorGroup,
    AktorKind, AktorMain, AktorMainSetup, AktorNew, AktorProcess, AktorRunnerSetup,
    AktorSetupError, AktorStart, AktorStartError, AktorStuck, aktor_app, aktor_main, aktor_runner,
    executor::FAIL_SPAWN,
    setup::group::{AktorLaunch, Launch},
    start_context::AktorStartContext,
};
use core::time::Duration;
use er::*;

struct Reset;
impl Drop for Reset {
    fn drop(&mut self) {
        FAIL_SPAWN.with(|setting| setting.set(None));
    }
}

const GRACE: Duration = Duration::from_secs(1);

fn empty(name: &str) -> impl AktorDefinition<Aktor<()>> + use<> {
    AktorNew {
        name: name.into(),
        kind: AktorKind::TokioThread {
            stuck: AktorStuck::Leave,
        },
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
        on_failure: Box::new(|(_, report)| eprintln!("{report}")),
        on_close: Box::new(|_| {}),
        grace: GRACE,
        process: AktorProcess::KeepRunning,
    });
    let (_, report) = er_assert_err!(started.await);

    assert!(report.contains("injected scheduling failure"), "{report}");

    Ok(())
}

#[tokio::test]
async fn thread_failure() -> ErTest {
    let app = aktor_main(AktorMainSetup {
        start: async |_| {},
        on_failure: Box::new(|(_, report)| eprintln!("{report}")),
        on_close: Box::new(|_| {}),
        grace: GRACE,
        process: AktorProcess::KeepRunning,
    })
    .await
    .er_test()?;

    let sibling = aktor_runner(
        &app,
        AktorRunnerSetup {
            start: async |runner| runner.start(empty("already started"), ()).await,
            on_close: crate::AktorOnClose::ToApp,
            grace: AktorGrace::Own(Duration::from_secs(1)),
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
            on_close: crate::AktorOnClose::ToApp,
            grace: AktorGrace::Own(Duration::from_secs(1)),
        },
    );
    let (error, _) = er_assert_err!(attempt.await);
    assert!(matches!(error, AktorStartError::NeverRan), "{error:?}");

    sibling
        .spawn(async {}, AktorAtStop::CanBeCut)
        .await
        .er_test()?;

    app.close_now().await.er_test()?;

    Ok(())
}

#[tokio::test]
async fn stop_during_registration() -> ErTest {
    struct Stop<A>(AktorMain, A);
    impl<A: Launch<AktorGroup>> Launch<AktorGroup> for Stop<A> {
        type Inputs = A::Inputs;
        type Given = A::Given;
        type Err = A::Err;
        type Shape = A::Shape;
        type Ready = A::Ready;

        const KIND: AktorExecution = A::KIND;

        fn actor_name(&self) -> &str {
            self.1.actor_name()
        }

        fn validate(&self) -> Result<(), AktorSetupError> {
            self.1.validate()
        }

        fn launch(
            self,
            context: AktorStartContext<AktorGroup>,
            inputs: A::Inputs,
        ) -> AktorLaunch<AktorGroup, Self> {
            self.0.close_now();
            self.1.launch(context, inputs)
        }
    }

    let app = aktor_app(AktorAppSetup {
        on_failure: Box::new(|(_, report)| eprintln!("{report}")),
        on_close: Box::new(|_| {}),
        grace: GRACE,
        process: AktorProcess::KeepRunning,
    });
    let racing = AktorNew {
        name: "racing".into(),
        kind: AktorKind::TokioThread {
            stuck: AktorStuck::Leave,
        },
        start: AktorStart::Ready(async || ()),
        end: (),
    };
    let start = aktor_runner(
        &app,
        AktorRunnerSetup {
            start: async |runner| {
                let start = runner.start(Stop(app.clone(), racing), ());
                tokio::join!(start, runner.start(empty("beside"), ())).0
            },
            on_close: crate::AktorOnClose::ToApp,
            grace: AktorGrace::LikeApp,
        },
    );
    let (error, _) = er_assert_err!(start.await);
    assert!(matches!(error, AktorStartError::Stopped));
    Ok(())
}
