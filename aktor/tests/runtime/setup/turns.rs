use super::*;

struct Busy {
    log: Arc<Mutex<Vec<&'static str>>>,
    rang: Arc<Notify>,
}

#[aktor]
fn note(busy: &mut Busy) {
    busy.log.lock().unwrap().push("call");
}

fn settle(busy: &mut Busy) -> AktorNext {
    let mut log = busy.log.lock().unwrap();
    log.push("turn");

    match log.len() {
        1 => AktorNext::At(AktorInstant::now() + Duration::from_millis(5)),
        2 => AktorNext::Now,
        3 => {
            busy.rang.notify_one();
            AktorNext::AfterCall
        }
        _ => AktorNext::AfterCall,
    }
}

macro_rules! busy {
    ($kind:expr, $log:expr, $rang:expr) => {{
        let (log, rang) = ($log.clone(), $rang.clone());

        AktorNew {
            name: "busy".into(),
            kind: $kind,
            start: AktorStart::Ready(async move || Busy { log, rang }),
            end: |busy: Busy| busy.log.lock().unwrap().push("end"),
        }
        .hooks(AktorHooks {
            turn: Some(settle),
            ..AktorHooks::NONE
        })
    }};
}

macro_rules! check {
    ($app:expr, $log:expr, $rang:expr) => {{
        let app = $app.await.er_test()?;
        tokio::time::timeout(Duration::from_secs(5), $rang.notified())
            .await
            .er_test()?;

        drop(note(&app).push());
        drop(note(&app).push());
        app.close_now().await.er_test()?;

        assert_eq!(
            *$log.lock().unwrap(),
            [
                "turn", "turn", "turn", "call", "turn", "call", "turn", "end"
            ]
        );
    }};
}

#[tokio::test]
async fn shared_kinds() -> ErTest {
    macro_rules! run {
        ($kind:expr) => {{
            let (log, rang) = (Arc::<Mutex<Vec<_>>>::default(), Arc::<Notify>::default());
            let actor = busy!($kind, log, rang);
            let app = aktor_main(main_setup(Duration::from_secs(5), async |app| {
                app.start(actor, ()).await
            }));
            check!(app, log, rang);
        }};
    }

    run!(AktorKind::TokioThread {
        stuck: AktorStuck::Cancel,
    });
    run!(AktorKind::TokioTask {
        stuck: AktorStuck::Cancel,
        runtime: tokio::runtime::Handle::current(),
    });
    #[cfg(feature = "std_thread")]
    run!(AktorKind::StdThread {
        stuck: AktorStuck::Cancel,
    });

    #[cfg(feature = "local")]
    {
        let executor = tokio::task::LocalSet::new();
        let running = executor.run_until(async {
            run!(AktorKind::TokioLocal {
                stuck: AktorStuck::Cancel,
                executor: &executor,
            });
            ErTest::Ok(())
        });
        running.await?;
    }
    Ok(())
}

#[cfg(feature = "local")]
#[tokio::test]
async fn local_kinds() -> ErTest {
    macro_rules! run {
        ($kind:expr) => {{
            let (log, rang) = (Arc::<Mutex<Vec<_>>>::default(), Arc::<Notify>::default());
            let actor = busy!($kind, log, rang);
            let app = aktor_main(local_setup(
                local::clock::Tokio,
                Duration::from_secs(5),
                async |app| app.start(actor, ()).await,
            ));
            check!(app, log, rang);
        }};
    }

    let executor = tokio::task::LocalSet::new();
    let running = executor.run_until(async {
        run!(AktorKind::Local {
            stuck: AktorStuck::Cancel,
        });
        run!(AktorKind::Custom {
            stuck: AktorStuck::Cancel,
            serve: local::serve,
        });
        ErTest::Ok(())
    });
    running.await
}

#[aktor]
fn count(turns: &mut u32) -> u32 {
    *turns
}

#[tokio::test]
async fn crash() -> ErTest {
    for crashes_at in [1, 2] {
        let actor = AktorNew {
            name: "busy".into(),
            kind: AktorKind::TokioThread {
                stuck: AktorStuck::Cancel,
            },
            start: AktorStart::Ready(async move || crashes_at),
            end: (),
        }
        .hooks(AktorHooks {
            turn: Some(|left| {
                *left -= 1;
                assert!(*left > 0, "settle died");
                AktorNext::AfterCall
            }),
            ..AktorHooks::NONE
        });

        let app = aktor_main(main_setup(Duration::from_secs(5), async |app| {
            app.start(actor, ()).await
        }));
        let report = match app.await {
            Ok(app) => {
                drop(count(&app).push());
                app.closed().await.unwrap_err().1
            }
            Err((_, report)) => report,
        };
        assert!(
            report.contains("Turn") && report.contains("settle died"),
            "{report}"
        );
    }
    Ok(())
}
