use super::*;
use aktor::local::clock::Tokio;
use core::time::Duration;
use std::{cell::Cell, rc::Rc};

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

    let (app, _) = runtime.block_on(executor.run_until(async {
        aktor_start(AktorSetup {
            actors: AktorNew {
                name: "local".into(),
                kind: AktorKind::Local::<Tokio, _, _>(move |future| {
                    spawn.spawn_local(future);
                    Ok::<(), ((), String)>(())
                }),
                start: AktorStart::Ready(async || ()),
                end: (),
                capacity: 1,
                hooks: AktorHooks::NONE,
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
            let (app, _) = aktor_start(AktorSetup {
                actors: AktorNew {
                    name: "sensor".into(),
                    kind: AktorKind::EmbassyCrossCore(|future| {
                        tokio::task::spawn_local(future);
                        Ok::<(), ((), String)>(())
                    }),
                    start: AktorStart::Ready(async || ()),
                    end: async |()| Err::<(), _>((Error, String::from("failed to save"))),
                    hooks: AktorHooks::NONE,
                    capacity: 1,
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
async fn increment(count: &mut usize) {
    *count += 1;
}

#[tokio::test]
async fn cast_after_admission() {
    let executor = tokio::task::LocalSet::new();
    executor
        .run_until(async {
            let (app, _) = aktor_start(AktorSetup {
                actors: AktorNew {
                    name: "counter".into(),
                    kind: AktorKind::TokioLocal {
                        executor: &executor,
                    },
                    start: AktorStart::Ready(async || 0usize),
                    end: async |count| assert_eq!(count, 1),
                    hooks: AktorHooks::NONE,
                    capacity: 1,
                },
                on_close: |_| {},
                grace: aktor::AktorGrace {
                    duration: Duration::from_secs(1),
                    process: aktor::AktorProcess::KeepRunning,
                },
            })
            .await
            .unwrap();

            let mut request = increment(&*app).into_future();
            let mut cx = core::task::Context::from_waker(core::task::Waker::noop());
            assert!(core::pin::Pin::new(&mut request).poll(&mut cx).is_pending());
            assert_eq!(
                core::pin::pin!(request.cast()).poll(&mut cx),
                core::task::Poll::Ready(())
            );

            assert!(!app.close_now().await.failed());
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
                // A cross core cast still answers with a delivery result.
                ($kind:expr, $grace:expr $(, $unwrap:ident)?) => {{
                    let (entered, flushing) = tokio::sync::oneshot::channel();
                    let (release, released) = tokio::sync::oneshot::channel();
                    let order = Rc::new(std::cell::RefCell::new(Vec::new()));
                    let database = order.clone();
                    let writer = order.clone();
                    let (app, _) = aktor_start(AktorSetup {
                        actors: (
                            AktorNew {
                                name: "database".into(),
                                kind: $kind,
                                start: AktorStart::Ready(async || ()),
                                end: move |()| database.borrow_mut().push("database"),
                                capacity: 1,
                                hooks: AktorHooks::NONE,
                            },
                            AktorNew {
                                name: "writer".into(),
                                kind: $kind,
                                start: AktorStart::Ready(async || ()),
                                end: async move |()| {
                                    entered.send(()).unwrap();
                                    released.await.unwrap();
                                    writer.borrow_mut().push("writer");
                                },
                                capacity: 1,
                                hooks: AktorHooks::NONE,
                            },
                        ),
                        grace: $grace,
                        on_close: |_| {},
                    })
                    .await
                    .unwrap();

                    crash(&app.0).cast().await $(.$unwrap())?;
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
                AktorGrace {
                    duration: Duration::from_secs(2),
                    process: AktorProcess::KeepRunning,
                }
            );
            let spawn = |future| {
                tokio::task::spawn_local(future);
                Ok::<(), ((), String)>(())
            };
            check!(
                AktorKind::Local::<Tokio, _, _>(spawn),
                Duration::from_secs(2)
            );
            #[cfg(feature = "embassy_cross_core")]
            check!(
                AktorKind::EmbassyCrossCore(spawn),
                Duration::from_secs(2),
                unwrap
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
                        ($kind:expr) => {{
                            let (app, _) = aktor_start(AktorSetup {
                                actors: AktorNew {
                                    name: "echo".into(),
                                    kind: $kind,
                                    start: AktorStart::Ready(async || ()),
                                    end: (),
                                    hooks: AktorHooks {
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
                                    },
                                    capacity: 1,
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
                                drop(call.send().await);
                                None
                            };

                            let report = app.wait_until_closed().await.to_string();
                            assert!(
                                report.contains("hook failed") && report.contains("value drop"),
                                "{report}"
                            );
                        }};
                    }

                    let spawn = |future| {
                        tokio::task::spawn_local(future);
                        Ok::<(), ((), String)>(())
                    };
                    check!(AktorKind::Local::<Tokio, _, _>(spawn));
                    #[cfg(feature = "embassy_cross_core")]
                    check!(AktorKind::EmbassyCrossCore(spawn));
                }
            }
        })
        .await;
}
