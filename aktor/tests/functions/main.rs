use aktor::*;

mod calls;
mod composition;
#[cfg(any(feature = "wasm_browser_workers", all(feature = "remote", unix)))]
mod data;
#[cfg(feature = "local")]
mod local;
mod location;
mod outputs;
#[cfg(feature = "testing")]
mod presets;
mod signatures;

fn start<Start, S, Form>(start: Start) -> (S::Value, AktorMain<S::Value>)
where
    Start: AsyncFnOnce(&AktorMainStarting) -> S,
    S: AktorJobOutput<Form, Value: Clone>,
{
    let started = aktor_main(AktorMainSetup {
        start,
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: std::time::Duration::from_secs(5),
            process: AktorProcess::KeepRunning,
        },
    });

    let app = aktor::executor::block_on(started).unwrap();
    (S::Value::clone(&app), app)
}

fn thread_actor<S: Send + 'static>(state: S) -> (Aktor<S>, AktorMain<Aktor<S>>) {
    let actor = AktorNew {
        name: "test".into(),
        kind: AktorKind::TokioThread(AktorStuck::Kill),
        start: AktorStart::Ready(async move || state),
        end: (),
    };

    start(async |app| app.start(actor, ()).await)
}

#[tokio::test]
async fn startup_context() {
    for capacity in [0, 1] {
        let start = aktor_main(AktorMainSetup {
            start: async |app| {
                app.start(
                    AktorNew {
                        name: "broken database".into(),
                        kind: AktorKind::TokioThread(AktorStuck::Kill),
                        start: AktorStart::Try(async || {
                            Err::<(), _>(((), String::from("failed to open")))
                        }),
                        end: (),
                    }
                    .capacity(capacity),
                    (),
                )
                .await
            },
            grace: AktorGrace {
                duration: core::time::Duration::from_secs(1),
                process: AktorProcess::KeepRunning,
            },
            on_close: |_| {},
        });

        let (_, report) = start.await.err().unwrap();
        assert!(
            report.contains("broken database") && report.contains("TokioThread"),
            "{report}"
        );
    }
}

#[tokio::test]
async fn macro_block_and_fn_ptr_lifetime() {
    macro_rules! define_op {
        ($name:ident, $value:ident, $body:block) => {
            #[aktor]
            async fn $name($value: &mut u32) -> u32 $body
        };
    }
    define_op!(bump, value, {
        *value += 1;
        *value
    });

    #[aktor]
    async fn inspect<'a>(_: &mut (), text: &'a str, callback: fn(&'a str) -> usize) -> usize {
        callback(text)
    }

    let mut count = 4;
    assert_eq!(bump(&mut count).await, 5);
    assert_eq!(inspect(&mut (), "aktor", str::len).await, 5);
}
