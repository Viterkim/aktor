use crate::{
    Aktor, AktorApp, AktorAppSetup, AktorAtStop, AktorDefinition, AktorExecution, AktorGroup,
    AktorKind, AktorNew, AktorProcess, AktorRunner, AktorRunnerSetup, AktorSetupError, AktorStart,
    AktorStartError, aktor_app, aktor_runner, aktor_start,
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

const GRACE: crate::AktorLimit = crate::AktorLimit::For(Duration::from_secs(1));

fn open() -> AktorApp {
    aktor_app(AktorAppSetup {
        on_failure: Box::new(|(_, report)| eprintln!("{report}")),
        on_close: Box::new(|_| {}),
        grace: GRACE,
        process: AktorProcess::KeepRunning,
    })
}

fn runner(app: &AktorApp) -> AktorRunner {
    aktor_runner(AktorRunnerSetup::InApp {
        app,
        on_close: crate::AktorOnClose::ToApp,
    })
}

fn empty(name: &str) -> impl AktorDefinition<Aktor<()>> + use<> {
    AktorNew {
        name: name.into(),
        kind: AktorKind::TokioThread,
        start: AktorStart::Ready(async || ()),
        end: (),
    }
}

#[tokio::test]
async fn observer_failure() -> ErTest {
    let _reset = Reset;

    let app = open();
    FAIL_SPAWN.with(|setting| setting.set(Some("aktor observer")));
    let (_, report) = er_assert_err!(aktor_start(&app, empty("cannot observe")).await);

    assert!(report.contains("injected scheduling failure"), "{report}");

    Ok(())
}

#[tokio::test]
async fn thread_failure() -> ErTest {
    let app = open();
    let sibling = aktor_start(runner(&app), empty("already started"))
        .await
        .er_test()?;

    let _reset = Reset;

    let room = runner(&app);
    FAIL_SPAWN.with(|setting| setting.set(Some("aktor owner")));
    let (error, _) = er_assert_err!(aktor_start(room, empty("cannot create thread")).await);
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
    struct Stop<A>(AktorApp, A);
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

    let app = open();
    let runner = runner(&app);
    let racing = AktorNew {
        name: "racing".into(),
        kind: AktorKind::TokioThread,
        start: AktorStart::Ready(async || ()),
        end: (),
    };
    let start = aktor_start(&runner, Stop(app.clone(), racing));
    let (started, _) = tokio::join!(start, aktor_start(&runner, empty("beside")));
    let (error, _) = er_assert_err!(started);
    assert!(matches!(error, AktorStartError::Stopped));
    Ok(())
}
