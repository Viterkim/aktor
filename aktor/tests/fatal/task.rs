use super::*;
use er::*;
use std::time::Duration;
use tokio::sync::Notify;

#[aktor]
async fn pending(state: &mut u32, entered: Arc<Notify>) {
    *state = 85;
    entered.notify_one();
    core::future::pending::<()>().await;
}

struct InputDrop;
impl Drop for InputDrop {
    fn drop(&mut self) {
        eprintln!("input dropped");
        panic!("input drop failed");
    }
}

#[aktor]
async fn queued(_: &mut u32, _: InputDrop) {}

#[test]
fn runtime() -> ErTest {
    let Ok(case) = std::env::var("AKTOR_TEST_CASE") else {
        for case in ["queue", "unwind"] {
            let output = support::run_test("task::runtime", case);
            assert!(
                output.status.success(),
                "{case}: {}",
                String::from_utf8_lossy(&output.stderr)
            );
        }

        return Ok(());
    };

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .er_test()?;
    let (group, in_line) = runtime.block_on(async {
        let actor = AktorNew {
            name: "cancelled queue".into(),
            kind: AktorKind::TokioTask {
                stuck: AktorStuck::Cancel,
                runtime: tokio::runtime::Handle::current(),
            },
            start: AktorStart::Ready(async || 0_u32),
            end: (),
        };
        let group = aktor_main(AktorMainSetup {
            start: async |app| app.start(actor, ()).await,
            on_failure: Box::new(|(_, report)| eprintln!("{report}")),
            on_close: Box::new(|_| {}),
            grace: Duration::from_secs(1),
            process: AktorProcess::KeepRunning,
        })
        .await
        .er_test()?;
        let entered = Arc::new(Notify::new());
        drop(pending(&group, entered.clone()).push());
        entered.notified().await;

        let mut call = queued(&group, InputDrop).into_future();
        assert!(support::poll(&mut call).is_pending());

        ErTest::Ok((group, call))
    })?;
    let complete = group.closed();

    if case == "unwind" {
        let outside = std::panic::AssertUnwindSafe(|| {
            let _runtime = runtime;
            panic!("outside");
        });
        assert!(std::panic::catch_unwind(outside).is_err());
    } else {
        drop(runtime);
    }

    let text = aktor_block_on(complete).unwrap_err().1;
    assert!(text.contains("input drop failed"), "{text}");
    drop(in_line);

    Ok(())
}

#[tokio::test]
async fn cancellation() -> ErTest {
    let cleaned = Arc::new(Mutex::new(None));
    let saved = cleaned.clone();
    let actors = aktor_main(AktorMainSetup {
        start: async |app| {
            app.start(
                AktorNew {
                    name: "cancelled task".into(),
                    kind: AktorKind::TokioTask {
                        stuck: AktorStuck::Cancel,
                        runtime: tokio::runtime::Handle::current(),
                    },
                    start: aktor::AktorStart::Ready(async || 0_u32),
                    end: async move |state: u32| {
                        *saved.lock().unwrap() = Some(state);
                    },
                },
                (),
            )
            .await
        },
        on_failure: Box::new(|(_, report)| eprintln!("{report}")),
        on_close: Box::new(|_| {}),
        grace: Duration::from_millis(400),
        process: aktor::AktorProcess::KeepRunning,
    })
    .await
    .er_test()?;

    let entered = Arc::new(Notify::new());

    drop(pending(&actors, entered.clone()).push());
    entered.notified().await;

    let closed = actors.close_now().await;

    assert!(closed.is_err(), "{closed:?}");
    assert_eq!(*cleaned.lock().unwrap(), Some(85));

    Ok(())
}
