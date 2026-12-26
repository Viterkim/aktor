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
                    stuck: AktorStuck::Cancel,
                    executor: &executor,
                },
                start: AktorStart::Ready(async || 7_u32),
                end: async move |_| cleanup.set(true),
            };

            let app = aktor_main(main_setup(Duration::from_secs(5), async |app| {
                app.start(actor, ()).await
            }))
            .await
            .er_test()?;
            drop(local_call(&app, async |_: &mut u32| panic!("operation died")).push());

            let queued = QueuedDrop;
            drop(local_call(&app, async move |_: &mut u32| drop(queued)).push());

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
            let cleaned = Rc::new(Cell::new(false));
            let cleanup = cleaned.clone();
            let ready_sibling = AktorNew {
                name: "ready sibling".into(),
                kind: AktorKind::TokioLocal {
                    stuck: AktorStuck::Cancel,
                    executor: &executor,
                },
                start: AktorStart::Ready(async || ()),
                end: async move |_| {
                    tokio::task::yield_now().await;
                    cleanup.set(true);
                },
            };
            let panicked_setup = AktorNew {
                name: "panicked setup".into(),
                kind: AktorKind::TokioLocal {
                    stuck: AktorStuck::Cancel,
                    executor: &executor,
                },
                start: AktorStart::Try(async || -> Result<(), ((), String)> {
                    panic!("local initialization sentinel")
                }),
                end: (),
            };

            let attempt = aktor_main(main_setup(Duration::from_secs(5), async |app| {
                app.start(ready_sibling, ()).await;
                app.start(panicked_setup, ()).await
            }));
            let (_, report) = er_assert_err!(attempt.await);

            assert!(report.contains("local initialization sentinel"), "{report}");
            assert!(cleaned.get());
            ErTest::Ok(())
        })
        .await
}
