#![cfg(all(feature = "tokio", not(target_family = "wasm")))]

use aktor::*;
use std::{
    sync::{Arc, mpsc},
    time::Duration,
};

fn own_runner(grace: AktorLimit) -> (AktorRunner, mpsc::Receiver<AktorClosed>) {
    let (notify, closed) = mpsc::channel();
    let runner = aktor_own_runner(AktorOwnRunnerSetup {
        on_close: Box::new(move |closed| notify.send(closed).unwrap()),
        grace,
        at_drop: AktorAtDrop::Wait,
    });

    (runner, closed)
}

fn thread(at_stop: AktorAtStop) -> AktorThreadSetup {
    AktorThreadSetup {
        name: "keys".into(),
        kind: AktorThreadKind::Std,
        stops: AktorStops::OnlyWithOwner,
        if_it_ends: AktorIfItEnds::OwnerGoesOn,
        at_stop,
    }
}

#[test]
fn save_on_stop() {
    let (runner, _closed) = own_runner(AktorLimit::Wait);
    let (mut changed, mut newest) = aktor_slot();
    let (save, saved) = mpsc::channel();
    let body = move |stop: AktorStopping| {
        aktor_block_on(stop.stopped());
        while let AktorWait::Ready(drawing) = newest.wait() {
            save.send(drawing).unwrap();
        }
    };
    aktor_thread(&runner, thread(AktorAtStop::MustFinish), body, |_| {});

    changed.send(7);
    drop(runner);
    assert_eq!(saved.try_recv(), Ok(7));
}

#[test]
fn stopped_during_a_change() {
    let (runner, _closed) = own_runner(AktorLimit::Wait);
    let (mut lines, mut newest) = aktor_slot();
    let (save, saved) = mpsc::channel();
    let body = move |_| {
        while let AktorWait::Ready(line) = newest.wait() {
            save.send(line).unwrap();
        }
    };
    let work = aktor_thread(&runner, thread(AktorAtStop::MustFinish), body, |_| {});

    lines.change(|line| {
        *line = Some(7);
        drop(work.close_now());
        std::thread::sleep(Duration::from_millis(20));
    });
    drop(runner);
    assert_eq!(saved.try_recv(), Ok(7));
}

#[test]
fn detach_blocked_stdin() {
    let (runner, closed) = own_runner(AktorLimit::Wait);
    let (_stdin, line) = mpsc::channel::<()>();
    let (enter, entered) = mpsc::channel();
    let (send, outcome) = mpsc::channel();
    let read = move |_| {
        enter.send(()).unwrap();
        let _ = line.recv();
    };
    let end = move |went| send.send(went).unwrap();
    aktor_thread(&runner, thread(AktorAtStop::CantStop), read, end);

    entered.recv().unwrap();
    drop(runner);
    assert!(matches!(outcome.try_recv(), Ok(AktorWent::StillRunning(_))));
    assert!(closed.try_recv().unwrap().is_ok());
}

#[test]
fn dropped_by_its_own_thread() {
    let (runner, closed) = own_runner(AktorLimit::Wait);
    let runner = Arc::new(runner);
    let (send_runner, last_handle) = mpsc::channel::<Arc<AktorRunner>>();
    let body = move |_| drop(last_handle.recv().unwrap());
    aktor_thread(&runner, thread(AktorAtStop::MustFinish), body, |_| {});

    send_runner.send(runner).unwrap();
    let closed = closed.recv_timeout(Duration::from_secs(5)).unwrap();
    assert!(closed.is_ok());
}

#[test]
fn dropped_by_spawned_task() {
    let (runner, closed) = own_runner(AktorLimit::Wait);
    let runner = Arc::new(runner);
    let (send_runner, last_handle) = tokio::sync::oneshot::channel::<Arc<AktorRunner>>();
    aktor_thread_async(
        &runner,
        AktorThreadAsyncSetup {
            name: "keys".into(),
            kind: AktorThreadAsyncKind::Tokio,
            stops: AktorStops::OnlyWithOwner,
            if_it_ends: AktorIfItEnds::OwnerGoesOn,
            at_stop: AktorAtStop::MustFinish,
        },
        async |_| {
            tokio::spawn(async { drop(last_handle.await) })
                .await
                .unwrap();
            tokio::task::spawn_blocking(|| {}).await.unwrap();
        },
        |_| {},
    );

    assert!(send_runner.send(runner).is_ok());
    drop(closed.recv_timeout(Duration::from_secs(5)).unwrap());
}

#[tokio::test]
async fn dropped_in_async_code() {
    let (runner, closed) = own_runner(AktorLimit::For(Duration::from_secs(5)));
    let setup = AktorThreadSetup {
        stops: AktorStops::OnlyWithOwner,
        if_it_ends: AktorIfItEnds::OwnerCloses,
        ..thread(AktorAtStop::MustFinish)
    };
    let body = |stop: AktorStopping| {
        aktor_block_on(stop.stopped());
        Err::<(), _>(std::fmt::Error)
    };
    aktor_thread(&runner, setup, body, |_| {});

    drop(runner);
    let (_, report) = closed.try_recv().unwrap().unwrap_err();
    assert!(report.contains("DroppedInAsyncCode"), "{report}");
}

#[test]
fn drop_cancels_timer() {
    let (send, fired) = mpsc::channel();
    let late = send.clone();
    let dropped = aktor_after(Duration::from_millis(1000), move || {
        late.send("dropped").unwrap()
    });
    let _kept = aktor_after(Duration::from_millis(1010), move || {
        send.send("kept").unwrap()
    });

    drop(dropped);
    assert_eq!(fired.recv(), Ok("kept"));
}
