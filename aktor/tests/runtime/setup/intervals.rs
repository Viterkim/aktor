use super::*;

#[tokio::test]
async fn hung_interval() -> ErTest {
    macro_rules! check {
        ($kind:expr) => {{
            let ticked = Arc::new(Notify::new());
            let tick = ticked.clone();
            let actor = AktorNew {
                name: "hung interval".into(),
                kind: $kind,
                start: AktorStart::Ready(async || 0_u32),
                end: (),
            }
            .hooks(AktorHooks {
                intervals: vec![AktorInterval::new(
                    Duration::from_millis(1),
                    async move |_: &mut u32| {
                        tick.notify_one();
                        core::future::pending::<()>().await
                    },
                )],
                ..AktorHooks::NONE
            });

            let app = aktor_main(main_setup(Duration::from_millis(200), async |app| {
                app.start(actor, ()).await
            }))
            .await
            .er_test()?;
            ticked.notified().await;

            let report = app.close_now().await.unwrap_err().1;
            assert!(report.contains("hung interval"), "{report}");
        }};
    }

    check!(AktorKind::TokioThread {
        stuck: AktorStuck::Cancel,
    });

    #[cfg(feature = "local")]
    {
        let executor = tokio::task::LocalSet::new();
        let running = executor.run_until(async {
            check!(AktorKind::TokioLocal {
                stuck: AktorStuck::Cancel,
                executor: &executor,
            });
            ErTest::Ok(())
        });
        running.await?;
    }
    Ok(())
}
