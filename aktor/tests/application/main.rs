#![cfg(not(target_family = "wasm"))]

use er::*;
#[cfg(feature = "macros")]
mod calls;

use aktor::*;
use std::{fmt, time::Duration};

#[path = "../support/mod.rs"]
pub mod support;

async fn start<S>(actor: impl AktorDefinition<Aktor<S>>) -> AktorMain<Aktor<S>> {
    aktor_main(AktorMainSetup {
        start: async |app| app.start(actor, ()).await,
        on_close: |_| {},
        grace: AktorGrace {
            duration: Duration::from_secs(5),
            process: AktorProcess::KeepRunning,
        },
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
        AktorJob::FinishBeforeEnd,
    );
    received.recv_timeout(Duration::from_secs(2)).er_test()?;

    executor::block_on(started.close_now())
        .into_result()
        .er_test()?;

    Ok(())
}

struct ApplicationError {
    app: AktorMain<Aktor<()>>,
    panic: bool,
}
impl fmt::Display for ApplicationError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.panic {
            panic!("application error format failed");
        }
        self.app.close_now();
        formatter.write_str("application error")
    }
}

#[test]
fn application_error() -> ErTest {
    let case = match std::env::var("AKTOR_TEST_CASE") {
        Ok(case) => Some(case),
        Err(std::env::VarError::NotPresent) => None,
        Err(error) => return Err(error.into()),
    };
    let Some(case) = case.filter(|case| case == "reentrant display" || case == "panicking display")
    else {
        for case in ["reentrant display", "panicking display"] {
            let output = support::run_test("application_error", case);
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
        }
        return Ok(());
    };

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .er_test()?;
    runtime.block_on(async {
        let (send, receive) = tokio::sync::oneshot::channel();
        let panic = case == "panicking display";
        let started = start(AktorNew {
            name: "application".into(),
            kind: AktorKind::TokioThread(AktorStuck::Kill),
            start: AktorStart::Ready(async || ()),
            end: async move |()| {
                let error = ApplicationError {
                    app: receive.await.unwrap(),
                    panic,
                };
                Err::<(), _>(((), error.to_string()))
            },
        })
        .await;
        let closing = started.close_now();
        assert!(send.send(started).is_ok());
        let report = closing.await;
        assert!(report.failed());
        if panic {
            assert!(
                report
                    .to_string()
                    .contains("application error format failed")
            );
        } else {
            assert!(report.to_string().contains("application error"));
        }

        ErTest::Ok(())
    })?;

    Ok(())
}
