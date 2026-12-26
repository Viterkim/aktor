use super::{soon::soon, *};
#[cfg(feature = "embassy_cross_core")]
use aktor::local::clock::Embassy;
use aktor::local::clock::Tokio;
use core::{
    future::pending,
    task::{Context, Waker},
    time::Duration,
};
use std::{cell::Cell, rc::Rc, sync::Arc, task::Wake};
use tokio::sync::oneshot;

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
            failure_ids: core::num::NonZeroU128::MIN,
            on_failure: |(_, report)| std::eprintln!("{report}"),
            spawn: move |future| {
                spawn.spawn_local(future);
            },
            start: async |app| {
                app.start(
                    AktorNew {
                        name: "local".into(),
                        kind: AktorKind::Local {
                            stuck: aktor::AktorStuck::Cancel,
                        },
                        start: AktorStart::Ready(async || ()),
                        end: (),
                    },
                    (),
                )
                .await
            },
            grace: Duration::from_secs(1),
            clock: Tokio,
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
                        start: async |app| {
                            let database = app.start(database, ()).await;
                            app.start(writer, ()).await;

                            database
                        },
                    })
                    .await
                    .unwrap();

                    drop(crash(&app).push());
                    let flushing = soon("the crash never got to the writer's `end`", flushing);
                    flushing.await.unwrap();
                    release.send(()).unwrap();
                    app.wait_until_closed().await;
                    assert_eq!(*order.borrow(), ["writer", "database"]);
                }};
            }

            check!(
                AktorKind::TokioLocal {
                    stuck: aktor::AktorStuck::Cancel,
                    executor: &executor
                },
                AktorMainSetup {
                    on_failure: Box::new(|(_, report)| eprintln!("{report}")),
                    on_close: Box::new(|_| {}),
                    grace: Duration::from_secs(2),
                    process: AktorProcess::KeepRunning,
                }
            );
            let spawn = |future| {
                tokio::task::spawn_local(future);
            };
            check!(
                AktorKind::Local {
                    stuck: aktor::AktorStuck::Cancel
                },
                AktorLocalMainSetup {
                    failure_ids: core::num::NonZeroU128::MIN,
                    on_failure: |(_, report)| std::eprintln!("{report}"),
                    clock: Tokio,
                    spawn,
                    on_close: |_| {},
                    grace: Duration::from_secs(2),
                }
            );
            #[cfg(feature = "embassy_cross_core")]
            check!(
                AktorKind::EmbassyCrossCore {
                    stuck: aktor::AktorStuck::Cancel
                },
                AktorLocalMainSetup {
                    failure_ids: core::num::NonZeroU128::MIN,
                    on_failure: |(_, report)| std::eprintln!("{report}"),
                    clock: Embassy,
                    spawn,
                    on_close: |_| {},
                    grace: Duration::from_secs(2),
                }
            );
        })
        .await;
}

macro_rules! local_app {
    ($grace:expr, $actor:expr) => {
        aktor_main(AktorLocalMainSetup {
            failure_ids: core::num::NonZeroU128::MIN,
            on_failure: |(_, report)| std::eprintln!("{report}"),
            clock: Tokio,
            spawn: |future| {
                tokio::task::spawn_local(future);
            },
            start: async |app| app.start($actor, ()).await,
            grace: $grace,
            on_close: |_| {},
        })
        .await
        .unwrap()
    };
}

struct BrokenValue;
impl Drop for BrokenValue {
    fn drop(&mut self) {
        panic!("value drop");
    }
}

#[aktor]
async fn echo(_: &mut (), value: BrokenValue) -> BrokenValue {
    value
}

#[tokio::test]
async fn hook_and_value_panic() {
    tokio::task::LocalSet::new()
        .run_until(async {
            for before in [true, false] {
                for latest in [true, false] {
                    let actor = AktorNew {
                        name: "echo".into(),
                        kind: AktorKind::Local {
                            stuck: aktor::AktorStuck::Cancel,
                        },
                        start: AktorStart::Ready(async || ()),
                        end: (),
                    }
                    .hooks(AktorHooks {
                        before_each: Some(Box::new(move |_: &mut (), _| {
                            if before {
                                panic!("hook failed");
                            }
                        })),
                        after_each: Some(Box::new(move |_: &mut (), _| {
                            if !before {
                                panic!("hook failed");
                            }
                        })),
                        ..AktorHooks::NONE
                    });
                    let app = local_app!(Duration::from_secs(2), actor);

                    let call = echo(&app, BrokenValue);
                    let _session = if latest {
                        Some(call.latest())
                    } else {
                        drop(call.push());
                        None
                    };

                    let closed = app.closed();
                    let report = soon("the panics never closed the app", closed)
                        .await
                        .unwrap_err()
                        .1;
                    assert!(
                        report.contains("hook failed") && report.contains("value drop"),
                        "{report}"
                    );
                }
            }
        })
        .await;
}

struct BrokenWaker;
impl Wake for BrokenWaker {
    fn wake(self: Arc<Self>) {
        panic!("waker failed");
    }
}

#[aktor]
async fn hold(_: &mut (), entered: oneshot::Sender<()>) {
    entered.send(()).unwrap();
    pending().await
}

#[tokio::test]
async fn waker_and_value_panic() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let waker = Waker::from(Arc::new(BrokenWaker));
            let mut context = Context::from_waker(&waker);

            for latest in [true, false] {
                let (saved, ended) = oneshot::channel();
                let actor = AktorNew {
                    name: "echo".into(),
                    kind: AktorKind::Local {
                        stuck: aktor::AktorStuck::Cancel,
                    },
                    start: AktorStart::Ready(async || ()),
                    end: move |()| saved.send(()).unwrap(),
                };
                let app = local_app!(Duration::from_millis(50), actor);

                let (entered, holding) = oneshot::channel();
                drop(hold(&app, entered).push());
                holding.await.unwrap();

                let mut waiting = Box::pin(async {
                    if latest {
                        let (_sender, mut results) = echo(&app, BrokenValue).latest();
                        results.next().await;
                    } else {
                        echo(&app, BrokenValue).await;
                    }
                });
                assert!(waiting.as_mut().poll(&mut context).is_pending());

                let report = app.close_now().await.unwrap_err().1;
                assert!(
                    report.contains("waker failed") && report.contains("value drop"),
                    "{report}"
                );
                assert!(ended.await.is_ok(), "{report}");
            }
        })
        .await;
}
