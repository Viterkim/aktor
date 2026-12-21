use super::*;
#[cfg(feature = "embassy_cross_core")]
use aktor::local::clock::Embassy;
use aktor::local::clock::Tokio;
use core::time::Duration;
use std::{cell::Cell, convert::Infallible, rc::Rc};

#[test]
fn cloned_app_owns_executor() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    let executor = Rc::new(tokio::task::LocalSet::new());
    let spawn = executor.clone();
    let callback = Rc::new(Cell::new(false));
    let called = callback.clone();

    let app = runtime.block_on(executor.run_until(async {
        aktor_main(AktorLocalMainSetup {
            clock: Tokio,
            spawn: move |future| {
                spawn.spawn_local(future);
            },
            start: async |app| {
                app.start(
                    AktorNew {
                        name: "local".into(),
                        kind: AktorKind::Local,
                        start: AktorStart::Ready(async || ()),
                        end: (),
                    },
                    (),
                )
                .await
            },
            grace: Duration::from_secs(1),
            on_close: move |_| called.set(true),
        })
        .await
        .unwrap()
    }));

    let clone = app.clone();
    drop(executor);
    drop(app);
    assert!(!callback.get());

    drop(clone);
    assert!(callback.get());
}

#[cfg(feature = "embassy_cross_core")]
#[tokio::test]
async fn cross_core_cleanup() {
    struct Error;
    impl Drop for Error {
        fn drop(&mut self) {
            panic!("dropped end error");
        }
    }

    tokio::task::LocalSet::new()
        .run_until(async {
            let app = aktor_main(AktorLocalMainSetup {
                clock: Embassy,
                spawn: |future| {
                    tokio::task::spawn_local(future);
                },
                start: async |app| {
                    app.start(
                        AktorNew {
                            name: "sensor".into(),
                            kind: AktorKind::EmbassyCrossCore,
                            start: AktorStart::Ready(async || ()),
                            end: async |()| Err::<(), _>((Error, String::from("failed to save"))),
                        },
                        (),
                    )
                    .await
                },
                grace: Duration::from_secs(1),
                on_close: |_| {},
            })
            .await
            .unwrap();

            let report = app.close_now().await.to_string();
            let (_, after_end) = report.split_once("failed to save").unwrap();
            assert!(after_end.contains("dropped end error"), "{report}");
        })
        .await;
}

#[aktor]
async fn crash(_: &mut ()) {
    panic!("database call failed");
}

#[tokio::test]
async fn crashed_database_waits_for_writer() {
    let executor = tokio::task::LocalSet::new();
    executor
        .run_until(async {
            macro_rules! check {
                ($kind:expr, $setup:ident { $($rest:tt)* }) => {{
                    let (entered, flushing) = tokio::sync::oneshot::channel();
                    let (release, released) = tokio::sync::oneshot::channel();
                    let order = Rc::new(std::cell::RefCell::new(Vec::new()));
                    let closed = order.clone();
                    let database = AktorNew {
                        name: "database".into(),
                        kind: $kind,
                        start: AktorStart::Ready(async || ()),
                        end: move |()| closed.borrow_mut().push("database"),
                    };
                    let flushed = order.clone();
                    let writer = AktorNew {
                        name: "writer".into(),
                        kind: $kind,
                        start: AktorStart::Ready(async || ()),
                        end: async move |()| {
                            entered.send(()).unwrap();
                            released.await.unwrap();
                            flushed.borrow_mut().push("writer");
                        },
                    };

                    let app = aktor_main($setup {
                        $($rest)*
                        start: async |app| -> Result<_, (Infallible, String)> {
                            let database = app.start(database, ()).await;
                            app.start(writer, ()).await;

                            Ok(database)
                        },
                        on_close: |_| {},
                    })
                    .await
                    .unwrap();

                    drop(crash(&app).push());
                    flushing.await.unwrap();
                    release.send(()).unwrap();
                    app.wait_until_closed().await;
                    assert_eq!(*order.borrow(), ["writer", "database"]);
                }};
            }

            check!(
                AktorKind::TokioLocal {
                    executor: &executor
                },
                AktorMainSetup {
                    grace: AktorGrace {
                        duration: Duration::from_secs(2),
                        process: AktorProcess::KeepRunning,
                    },
                }
            );
            let spawn = |future| {
                tokio::task::spawn_local(future);
            };
            check!(
                AktorKind::Local,
                AktorLocalMainSetup {
                    clock: Tokio,
                    spawn,
                    grace: Duration::from_secs(2),
                }
            );
            #[cfg(feature = "embassy_cross_core")]
            check!(
                AktorKind::EmbassyCrossCore,
                AktorLocalMainSetup {
                    clock: Embassy,
                    spawn,
                    grace: Duration::from_secs(2),
                }
            );
        })
        .await;
}

struct BrokenValue;
impl Drop for BrokenValue {
    fn drop(&mut self) {
        panic!("value drop");
    }
}

#[aktor(latest)]
async fn echo(_: &mut (), value: BrokenValue) -> BrokenValue {
    value
}

#[tokio::test]
async fn hook_and_value_panic() {
    tokio::task::LocalSet::new()
        .run_until(async {
            for before in [true, false] {
                for latest in [true, false] {
                    macro_rules! check {
                        ($kind:expr, $clock:expr) => {{
                            let app = aktor_main(AktorLocalMainSetup {
                                clock: $clock,
                                spawn: |future| {
                                    tokio::task::spawn_local(future);
                                },
                                start: async |app| {
                                    app.start(
                                        AktorNew {
                                            name: "echo".into(),
                                            kind: $kind,
                                            start: AktorStart::Ready(async || ()),
                                            end: (),
                                        }
                                        .hooks(AktorHooks {
                                            before_each: move |_: &mut (), _| {
                                                if before {
                                                    panic!("hook failed");
                                                }
                                            },
                                            after_each: move |_: &mut (), _| {
                                                if !before {
                                                    panic!("hook failed");
                                                }
                                            },
                                            intervals: vec![],
                                        }),
                                        (),
                                    )
                                    .await
                                },
                                grace: Duration::from_secs(2),
                                on_close: |_| {},
                            })
                            .await
                            .unwrap();

                            let call = echo(&app, BrokenValue);
                            let _session = if latest {
                                Some(call.latest())
                            } else {
                                drop(call.push());
                                None
                            };

                            let report = app.wait_until_closed().await.to_string();
                            assert!(
                                report.contains("hook failed") && report.contains("value drop"),
                                "{report}"
                            );
                        }};
                    }

                    check!(AktorKind::Local, Tokio);
                    #[cfg(feature = "embassy_cross_core")]
                    check!(AktorKind::EmbassyCrossCore, Embassy);
                }
            }
        })
        .await;
}
