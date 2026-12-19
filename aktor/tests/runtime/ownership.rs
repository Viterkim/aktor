use super::*;
use er::*;

#[cfg(feature = "testing")]
mod native {
    use super::*;
    use std::{
        pin::Pin,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
        task::{Context, Waker},
    };

    struct Count(Arc<AtomicUsize>);
    impl Drop for Count {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[tokio::test]
    async fn cancel() -> ErTest {
        let (actor, app) = thread_actor(Vec::new(), 1).await;
        let release = hold(&actor).await;
        drop(call(&actor, async |rows| rows.push("unpolled")));
        let first = call(&actor, async |rows| rows.push("first")).send().await;

        let drops = Arc::new(AtomicUsize::new(0));
        let input = Count(drops.clone());
        let mut canceled = call(&actor, async move |rows| {
            drop(input);
            rows.push("canceled");
        });
        assert!(poll(&mut canceled).is_pending());
        drop(canceled);
        assert_eq!(drops.load(Ordering::SeqCst), 1);

        release.send(()).er_test()?;
        first.await;
        assert_eq!(call(&actor, async |rows| rows.clone()).await, vec!["first"]);

        assert!(!app.close_now().await.failed());

        Ok(())
    }

    #[tokio::test]
    async fn abandon() -> ErTest {
        let (actor, app) = thread_actor(0, 1).await;
        let release = hold(&actor).await;
        let mut reply = call(&actor, async |state| *state += 1).send().await;

        let wake = Arc::new(support::CountWake::default());
        let weak = Arc::downgrade(&wake);
        let waker = Waker::from(wake);
        assert!(
            Pin::new(&mut reply)
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        drop(waker);
        drop(reply);
        assert!(weak.upgrade().is_none());

        release.send(()).er_test()?;
        assert_eq!(call(&actor, async |s| *s).await, 1);

        assert!(!app.close_now().await.failed());

        Ok(())
    }

    #[tokio::test]
    async fn output() -> ErTest {
        let (actor, app) = thread_actor((), 1).await;
        for finish_first in [false, true] {
            let release = hold(&actor).await;
            let drops = Arc::new(AtomicUsize::new(0));
            let input = Count(drops.clone());
            let reply = call(&actor, async move |_| input).send().await;

            if finish_first {
                release.send(()).er_test()?;
                call(&actor, async |_| ()).await;
                assert_eq!(drops.load(Ordering::SeqCst), 0);
                drop(reply);
            } else {
                drop(reply);
                assert_eq!(drops.load(Ordering::SeqCst), 0);
                release.send(()).er_test()?;
                call(&actor, async |_| ()).await;
            }
            assert_eq!(drops.load(Ordering::SeqCst), 1);
        }

        for take in [false, true] {
            let drops = Arc::new(AtomicUsize::new(0));
            let input = Count(drops.clone());
            let mut reply = call(&actor, async move |_| input).send().await;
            call(&actor, async |_| ()).await;

            let output = if take {
                let output = reply.try_take().er_test()?;
                assert!(reply.try_take().is_none());
                output
            } else {
                reply.await
            };
            assert_eq!(drops.load(Ordering::SeqCst), 0);
            drop(output);
            assert_eq!(drops.load(Ordering::SeqCst), 1);
        }

        let drops = Arc::new(AtomicUsize::new(0));
        let input = Count(drops.clone());
        let reply = call(&actor, async move |_| {
            let _input = input;
            panic!("operation failed");
        })
        .send()
        .await;
        assert!(futures_util::FutureExt::now_or_never(reply).is_none());
        assert!(app.wait_until_closed().await.failed());
        assert_eq!(drops.load(Ordering::SeqCst), 1);

        Ok(())
    }

    #[tokio::test]
    async fn reply_wake() -> ErTest {
        let (actor, app) = thread_actor(85, 1).await;
        let release = hold(&actor).await;
        let mut reply = call(&actor, async |s| *s).send().await;
        let count = Arc::new(support::CountWake::default());
        let waker = Waker::from(count.clone());

        assert!(
            Pin::new(&mut reply)
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        assert!(reply.try_take().is_none());

        release.send(()).er_test()?;
        call(&actor, async |_| ()).await;
        assert!(
            count.0.load(Ordering::Relaxed) > 0,
            "try_take replaced the reply waker"
        );
        assert_eq!(reply.try_take(), Some(85));

        assert!(!app.close_now().await.failed());

        Ok(())
    }
}

#[cfg(all(feature = "local", feature = "macros"))]
async fn local_app(
    executor: &tokio::task::LocalSet,
    state: std::rc::Rc<std::cell::Cell<u32>>,
    grace: Duration,
) -> AktorStarted<AktorLocal<std::rc::Rc<std::cell::Cell<u32>>, (), local::clock::Tokio>> {
    aktor_start(AktorSetup {
        actors: AktorNew {
            name: "local".into(),
            kind: AktorKind::TokioLocal { executor },
            start: AktorStart::Ready(async move || state),
            end: (),
        }
        .capacity(1),
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: grace,
            process: aktor::AktorProcess::KeepRunning,
        },
    })
    .await
    .unwrap()
    .0
}

#[cfg(all(feature = "local", feature = "macros"))]
#[tokio::test]
async fn local_cut() {
    use std::{cell::Cell, rc::Rc};

    let executor = tokio::task::LocalSet::new();
    let state = Rc::new(Cell::new(0));
    let opening = local_app(&executor, state.clone(), Duration::from_millis(50));
    let app = executor.run_until(opening).await;

    local_values::count(&*app).cast().await;
    app.close_now().await;
    executor.await;

    assert_eq!(state.get(), 0);
}

#[cfg(all(feature = "local", feature = "macros"))]
#[tokio::test]
async fn local_waiting() {
    use local_values::{Input, add};
    use std::{cell::Cell, rc::Rc};

    let executor = tokio::task::LocalSet::new();
    executor
        .run_until(async {
            let state = Rc::new(Cell::new(0));
            let app = local_app(&executor, state.clone(), Duration::from_secs(1)).await;
            let drops = Rc::new(Cell::new(0));
            let input = |value| Input {
                drops: drops.clone(),
                value,
            };

            // Nothing yields to the actor until `first` is awaited, so the mailbox stays full.
            let first = add(&*app, input(1)).send().await;
            let mut abandoned = add(&*app, input(100)).into_future();
            assert!(poll(&mut abandoned).is_pending());
            drop(abandoned);
            assert_eq!(drops.get(), 1);

            let mut waiting = add(&*app, input(10)).into_future();
            assert!(poll(&mut waiting).is_pending());
            assert_eq!(first.await.0.get(), 1);
            let reply = waiting.send().await;
            assert_eq!(reply.await.0.get(), 11);
            assert_eq!(drops.get(), 3);

            let mut admitted = add(&*app, input(1000)).into_future();
            assert!(poll(&mut admitted).is_pending());
            let closing = app.close_now();
            let reply = admitted.send().await;
            closing.await;
            assert_eq!(reply.await.0.get(), 1011);
            assert_eq!(drops.get(), 4);
        })
        .await;
}

#[cfg(all(feature = "local", feature = "macros"))]
#[tokio::test]
async fn local_consumed() {
    use local_values::count;
    use std::{cell::Cell, rc::Rc};

    let executor = tokio::task::LocalSet::new();
    executor
        .run_until(async {
            for extract in 0..2 {
                let state = Rc::new(Cell::new(0));
                let app = local_app(&executor, state.clone(), Duration::from_secs(1)).await;
                let mut request = count(&*app).into_future();
                assert!(poll(&mut request).is_pending());
                (&mut request).await;

                let panic = match extract {
                    0 => panics(async { drop(request.send().await) }).await,
                    _ => panics(request.cast()).await,
                };
                assert!(panic);
                assert_eq!(state.get(), 1);
                app.close_now().await;
            }
        })
        .await;
}

#[cfg(all(feature = "local", feature = "macros"))]
mod local_values {
    use super::*;
    use std::{cell::Cell, rc::Rc};

    pub struct Input {
        pub drops: Rc<Cell<usize>>,
        pub value: u32,
    }
    impl Drop for Input {
        fn drop(&mut self) {
            self.drops.set(self.drops.get() + 1);
        }
    }

    pub struct Output(pub Rc<Cell<u32>>);

    #[aktor(latest)]
    pub async fn add(state: &mut Rc<Cell<u32>>, input: Input) -> Output {
        state.set(state.get() + input.value);
        Output(state.clone())
    }

    #[aktor]
    pub async fn count(state: &mut Rc<Cell<u32>>) {
        state.set(state.get() + 1);
    }
}

#[cfg(all(feature = "embassy_cross_core", feature = "macros"))]
#[tokio::test]
async fn cross_core_consumed() -> ErTest {
    use local_values::count;
    use std::{cell::Cell, rc::Rc};

    tokio::task::LocalSet::new()
        .run_until(async {
            for extract in 0..2 {
                let state = Rc::new(Cell::new(0));
                let owned = state.clone();
                let (app, _) = aktor_start(AktorSetup {
                    actors: AktorNew {
                        name: "counter".into(),
                        kind: AktorKind::EmbassyCrossCore,
                        start: AktorStart::Ready(async move || owned),
                        end: (),
                    },
                    grace: AktorLocalGrace {
                        duration: Duration::from_secs(1),
                        spawn: |future| {
                            tokio::task::spawn_local(future);
                        },
                    },
                    on_close: |_| {},
                })
                .await
                .er_test()?;

                let mut request = count(&app).into_future();
                (&mut request).await.er_test()?;

                let panic = match extract {
                    0 => panics(request.send()).await,
                    _ => panics(request.cast()).await,
                };
                assert!(panic);
                assert_eq!(state.get(), 1);
                app.close_now().await;
            }

            ErTest::Ok(())
        })
        .await
}
