use super::*;

struct QueuedDrop;
impl Drop for QueuedDrop {
    fn drop(&mut self) {
        panic!("queued input drop died");
    }
}

#[tokio::test]
async fn queued_drop_primary() -> ErTest {
    let executor = tokio::task::LocalSet::new();
    executor
        .run_until(async {
            let cleaned = Rc::new(Cell::new(false));
            let cleanup = cleaned.clone();
            let actor = AktorNew {
                name: "queued drop".into(),
                kind: AktorKind::TokioLocal {
                    executor: &executor,
                },
                start: AktorStart::Ready(async || 7_u32),
                end: async move |_| cleanup.set(true),
            };

            let app = support::test_app(Duration::from_secs(5));
            let actor = aktor_start(&app, actor).await.er_test()?;
            drop(local_call(&actor, async |_: &mut u32| panic!("operation died")).push());

            let queued = QueuedDrop;
            drop(local_call(&actor, async move |_: &mut u32| drop(queued)).push());

            let report = app.closed().await.unwrap_err().1;
            assert!(report.contains("queued input drop died"), "{report}");
            assert!(cleaned.get());
            ErTest::Ok(())
        })
        .await
}

#[tokio::test]
async fn initialization() -> ErTest {
    let executor = tokio::task::LocalSet::new();
    executor
        .run_until(async {
            let panicked_setup = AktorNew {
                name: "panicked setup".into(),
                kind: AktorKind::TokioLocal {
                    executor: &executor,
                },
                start: AktorStart::Try(async || -> Result<(), ((), String)> {
                    panic!("local initialization sentinel")
                }),
                end: (),
            };

            let app = support::test_app(Duration::from_secs(5));
            let (_, report) = er_assert_err!(aktor_start(&app, panicked_setup).await);

            assert!(report.contains("local initialization sentinel"), "{report}");
            ErTest::Ok(())
        })
        .await
}
