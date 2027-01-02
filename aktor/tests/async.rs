pub mod support;

use aktor::*;
use er::*;
use std::{cell::RefCell, rc::Rc, sync::Arc, thread, time::Duration};
use support::start;
use tokio::sync::oneshot;

struct State {
    values: Rc<RefCell<Vec<u32>>>,
    owner: thread::ThreadId,
    timer: std::pin::Pin<Box<tokio::time::Sleep>>,
}

#[aktor]
async fn append(state: &mut State, value: u32) -> usize {
    assert_eq!(thread::current().id(), state.owner);
    let mut values = state.values.borrow_mut();
    values.push(value);
    values.len()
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
    let before = state.values.borrow().len();

    state.timer.as_mut().await;
    append(state, 2).await;

    before
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ownership() -> ErTest {
    let (actor, app) = start(AktorNew {
        name: "async owner".into(),
        kind: AktorKind::TokioThread,
        start: AktorStart::Ready(async || {
            let state = State {
                values: Rc::new(RefCell::new(Vec::new())),
                owner: thread::current().id(),
                timer: Box::pin(tokio::time::sleep(Duration::from_millis(100))),
            };

            tokio::time::sleep(Duration::from_millis(1)).await;

            state
        }),
        end: (),
    })
    .await
    .unwrap();

    let (started, running) = oneshot::channel();
    let (release, blocked) = oneshot::channel();
    let first_handle = actor.clone();
    let first = tokio::spawn(async move { wait(&first_handle, started, blocked).await });

    running.await.er_test()?;

    let second = finish(&actor).push();
    release.send(()).er_test()?;

    assert_eq!(first.await.er_test()?, 1);
    assert_eq!(second.await, 1);

    app.close_now().await.er_test()?;

    Ok(())
}

#[aktor]
async fn fail(state: &mut State) {
    tokio::task::yield_now().await;
    state.values.borrow_mut().push(9);
    panic!("after await");
}

#[tokio::test]
async fn panic_after_await() -> ErTest {
    let cleaned = Arc::new(parking_lot::Mutex::new(None));
    let observed = cleaned.clone();
    let (actor, app) = start(AktorNew {
        name: "async failure".into(),
        kind: AktorKind::TokioThread,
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
    })
    .await
    .unwrap();

    drop(fail(&actor).push());

    let report = app.closed().await.unwrap_err().1;
    assert!(report.contains("after await"), "{report}");
    assert!(report.contains("cleanup failed too"), "{report}");
    assert_eq!(*cleaned.lock(), Some(vec![9]));

    Ok(())
}
