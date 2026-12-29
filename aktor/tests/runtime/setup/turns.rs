use super::*;

struct Busy {
    log: Arc<Mutex<Vec<&'static str>>>,
    ready: Arc<Notify>,
}

#[aktor]
fn note(busy: &mut Busy) {
    busy.log.lock().unwrap().push("call");
}

fn turn(busy: &mut Busy) -> AktorNext {
    let mut log = busy.log.lock().unwrap();
    log.push("turn");

    match log.len() {
        1 => AktorNext::At(AktorInstant::now() + Duration::from_millis(5)),
        2 => AktorNext::Now,
        3 => {
            busy.ready.notify_one();
            AktorNext::AfterCall
        }
        _ => AktorNext::AfterCall,
    }
}

macro_rules! check {
    ($setup:ident($($clock:expr)?), $kind:expr) => {{
        let log = Arc::new(Mutex::new(Vec::new()));
        let ready = Arc::new(Notify::new());
        let busy = Busy {
            log: log.clone(),
            ready: ready.clone(),
        };
        let actor = AktorNew {
            name: "busy".into(),
            kind: $kind,
            start: AktorStart::Ready(async move || busy),
            end: |busy: Busy| busy.log.lock().unwrap().push("end"),
        }
        .hooks(AktorHooks {
            turn: Some(turn),
            ..AktorHooks::NONE
        });

        let timeout = Duration::from_secs(5);
        let app = aktor_main($setup($($clock,)? timeout, async |app| {
            app.start(actor, ()).await
        }))
        .await
        .er_test()?;
        tokio::time::timeout(timeout, ready.notified()).await?;

        drop(note(&app).push());
        drop(note(&app).push());
        app.close_now().await.er_test()?;

        assert_eq!(
            *log.lock().unwrap(),
            [
                "turn", "turn", "turn", "call", "turn", "call", "turn", "end"
            ]
        );
    }};
}

#[tokio::test]
async fn shared_kinds() -> ErTest {
    check!(main_setup(), AktorKind::TokioThread);
    check!(
        main_setup(),
        AktorKind::TokioTask {
            runtime: tokio::runtime::Handle::current(),
        }
    );
    #[cfg(feature = "std_thread")]
    check!(main_setup(), AktorKind::StdThread);

    #[cfg(feature = "local")]
    {
        let executor = tokio::task::LocalSet::new();
        executor
            .run_until(async {
                check!(
                    main_setup(),
                    AktorKind::TokioLocal {
                        executor: &executor,
                    }
                );
                ErTest::Ok(())
            })
            .await?;
    }
    Ok(())
}

#[cfg(feature = "local")]
#[tokio::test]
async fn local_kinds() -> ErTest {
    tokio::task::LocalSet::new()
        .run_until(async {
            check!(local_setup(local::clock::Tokio), AktorKind::Local);
            check!(
                local_setup(local::clock::Tokio),
                AktorKind::Custom {
                    serve: local::serve,
                }
            );
            ErTest::Ok(())
        })
        .await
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
            kind: AktorKind::TokioThread,
            start: AktorStart::Ready(async move || crashes_at),
            end: (),
        }
        .hooks(AktorHooks {
            turn: Some(|remaining| {
                *remaining -= 1;
                assert!(*remaining > 0, "settle died");
                AktorNext::AfterCall
            }),
            ..AktorHooks::NONE
        });

        let app = support::start(actor);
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
