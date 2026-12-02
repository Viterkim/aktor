#![cfg(all(feature = "tokio", not(target_family = "wasm")))]

use er::*;
#[cfg(feature = "macros")]
mod calls;

use aktor::*;
use std::{fmt, time::Duration};

#[path = "../support/mod.rs"]
pub mod support;

#[test]
fn closed_runtime() -> ErTest {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .er_test()?;
    let started = aktor_start(AktorSetup {
        actors: support::thread_actor((), 1),
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(3),
            stuck: AktorGroupStuck::KeepRunning,
        },
    });
    let (started, _) = runtime.block_on(started).er_test()?;
    drop(runtime);

    let (sent, received) = std::sync::mpsc::channel();
    started.spawn(
        async move { sent.send(()).unwrap() },
        AktorJob::FinishBeforeEnd,
    );
    received.recv_timeout(Duration::from_secs(2)).er_test()?;
    let control = tokio::runtime::Builder::new_current_thread()
        .build()
        .er_test()?;
    let (observed, runtime_id) = tokio::sync::oneshot::channel();
    control.spawn(async move {
        observed
            .send(tokio::runtime::Handle::current().id())
            .unwrap()
    });
    assert_eq!(
        control.block_on(runtime_id).er_test()?,
        control.handle().id()
    );
    started.close_now();
    assert!(!executor::block_on(started.wait_until_closed()).failed());

    Ok(())
}

struct ApplicationError {
    app: AktorStarted<Aktor<()>>,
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
        let started = aktor_start(AktorSetup {
            actors: AktorNew {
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
                capacity: 1,
                hooks: AktorHooks::NONE,
            },
            on_close: |_| {},
            grace: aktor::AktorGrace {
                duration: Duration::from_secs(5),
                stuck: AktorGroupStuck::KeepRunning,
            },
        });
        let (started, _) = started.await.er_test()?;
        started.close_now();
        let closing = started.wait_until_closed();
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
