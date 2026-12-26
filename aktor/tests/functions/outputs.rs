use super::*;
use er::*;
use std::rc::Rc;

#[aktor]
fn local_value(state: &Rc<u32>, value: Rc<u32>) -> Rc<u32> {
    Rc::new(**state + *value)
}

#[tokio::test]
async fn local_results() -> ErTest {
    let value = Rc::new(85);
    let executor = tokio::task::LocalSet::new();
    executor
        .run_until(async {
            let app = aktor_main(AktorMainSetup {
                start: async |app| {
                    app.start(
                        AktorNew {
                            name: "local results".into(),
                            kind: AktorKind::TokioLocal {
                                stuck: aktor::AktorStuck::Cancel,
                                executor: &executor,
                            },
                            start: AktorStart::Ready(async move || value),
                            end: (),
                        },
                        (),
                    )
                    .await
                },
                on_failure: Box::new(|(_, report)| eprintln!("{report}")),
                on_close: Box::new(|_| {}),
                grace: std::time::Duration::from_secs(1),
                process: aktor::AktorProcess::KeepRunning,
            })
            .await
            .er_test()?;
            assert_eq!(*local_value(&*app, Rc::new(5)).await, 90);

            let (sender, mut results) = local_value::latest(&*app);

            sender.send(Rc::new(10));
            assert_eq!(*results.next().await.unwrap(), 95);
            drop(sender);
            drop(results);
            app.close_now().await.er_test()?;
            ErTest::Ok(())
        })
        .await?;

    Ok(())
}
