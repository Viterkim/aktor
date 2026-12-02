#![cfg(feature = "macros")]

use aktor::*;
use er::*;
use std::{cell::RefCell, rc::Rc, sync::Arc, thread, time::Duration};
use tokio::sync::oneshot;

struct State {
    values: Rc<RefCell<Vec<u32>>>,
    owner: thread::ThreadId,
    timer: std::pin::Pin<Box<tokio::time::Sleep>>,
}

fn start<Path, Actors: AktorActors<Path, Group = AktorGroup>>(
    actors: Actors,
) -> AktorStarting<Actors> {
    aktor_start(AktorSetup {
        actors,
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(5),
            stuck: AktorGroupStuck::KeepRunning,
        },
    })
}

#[aktor]
async fn append(state: &mut State, value: u32) -> usize {
    assert_eq!(thread::current().id(), state.owner);
    state.values.borrow_mut().push(value);

    state.values.borrow().len()
}

#[aktor]
async fn wait(
    state: &mut State,
    started: oneshot::Sender<()>,
    release: oneshot::Receiver<()>,
) -> usize {
    let values = state.values.clone();

    started.send(()).unwrap();
    release.await.unwrap();

    assert!(Rc::ptr_eq(&values, &state.values));
    append(state, 1).await
}

#[aktor]
async fn finish(state: &mut State) -> usize {
    state.timer.as_mut().await;

    append(state, 2).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ownership() -> ErTest {
    let cleaned = Arc::new(parking_lot::Mutex::new(None));
    let observed = cleaned.clone();
    let actors = start(AktorNew {
        name: "async owner".into(),
        kind: AktorKind::TokioThread(AktorStuck::Kill),
        start: AktorStart::Ready(async || {
            let state = State {
                values: Rc::new(RefCell::new(Vec::new())),
                owner: thread::current().id(),
                timer: Box::pin(tokio::time::sleep(Duration::from_millis(100))),
            };

            tokio::time::sleep(Duration::from_millis(1)).await;

            state
        }),
        end: async move |state: State| {
            tokio::time::sleep(Duration::from_millis(1)).await;
            assert_eq!(thread::current().id(), state.owner);
            *observed.lock() = Some(state.values.borrow().clone());
        },
        hooks: AktorHooks::NONE,
        capacity: 2,
    });
    let (actors, _) = actors.await.er_test()?;
    let database = &actors;

    let (started, running) = oneshot::channel();
    let (release, blocked) = oneshot::channel();
    let first_handle = actors.clone();
    let first = tokio::spawn(async move { wait(&first_handle, started, blocked).await });

    running.await.er_test()?;

    let mut second = finish(database).send().await;

    assert!(
        tokio::time::timeout(Duration::from_millis(10), &mut second)
            .await
            .is_err()
    );

    release.send(()).er_test()?;
    assert_eq!(first.await.er_test()?, 1);
    assert_eq!(second.await, 2);

    actors.close_now();
    assert!(!actors.wait_until_closed().await.failed());

    assert_eq!(*cleaned.lock(), Some(vec![1, 2]));

    Ok(())
}

#[aktor(latest)]
async fn fail(state: &mut State) {
    tokio::task::yield_now().await;
    state.values.borrow_mut().push(9);
    panic!("after await");
}

#[tokio::test]
async fn panic_after_await() -> ErTest {
    let cleaned = Arc::new(parking_lot::Mutex::new(None));
    let observed = cleaned.clone();
    let actors = start(AktorNew {
        name: "async failure".into(),
        kind: AktorKind::TokioThread(AktorStuck::Kill),
        start: AktorStart::Ready(async || State {
            values: Rc::new(RefCell::new(Vec::new())),
            owner: thread::current().id(),
            timer: Box::pin(tokio::time::sleep(Duration::from_millis(1))),
        }),
        end: async move |state: State| {
            tokio::task::yield_now().await;
            *observed.lock() = Some(state.values.borrow().clone());

            Err::<(), _>(((), String::from("cleanup failed too")))
        },
        hooks: AktorHooks::NONE,
        capacity: 1,
    });
    let (actors, _) = actors.await.er_test()?;
    let database = &actors;

    // A grouped actor's lost reply parks, so only send it.
    drop(fail(database).send().await);

    let report = actors.wait_until_closed().await.to_string();
    assert!(report.contains("after await"));
    assert!(report.contains("cleanup failed too"));
    assert_eq!(*cleaned.lock(), Some(vec![9]));
    actors.close_now();
    assert!(actors.wait_until_closed().await.failed());

    Ok(())
}

#[tokio::test]
async fn completion() -> ErTest {
    let actors = start(AktorNew {
        name: "owned cleanup".into(),
        kind: AktorKind::TokioThread(AktorStuck::Kill),
        start: AktorStart::Ready(async || 0usize),
        end: async |_| Err::<(), _>(((), String::from("database connection stayed open"))),
        hooks: AktorHooks::NONE,
        capacity: 1,
    });
    let (actors, _) = actors.await.er_test()?;

    actors.close_now();
    let report = actors.wait_until_closed().await.to_string();
    let repeated = actors.wait_until_closed().await.to_string();
    assert!(report.contains("database connection stayed open"));
    assert!(repeated.contains("database connection stayed open"));

    Ok(())
}
