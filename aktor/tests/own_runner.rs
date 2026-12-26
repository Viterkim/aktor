#![cfg(all(feature = "tokio", not(target_family = "wasm")))]

use aktor::*;
use std::{
    sync::{Arc, mpsc},
    time::Duration,
};

fn own(grace: Duration) -> (AktorRunner, mpsc::Receiver<AktorClosed>) {
    let (tell, closed) = mpsc::channel();
    let own = aktor_own_runner(AktorOwnRunnerSetup {
        on_close: Box::new(move |closed| tell.send(closed).unwrap()),
        grace,
        at_drop: AktorAtDrop::Wait,
    });

    (own, closed)
}

fn thread(at_stop: AktorAtStop) -> AktorThreadSetup {
    AktorThreadSetup {
        name: "keys".into(),
        kind: AktorThreadKind::Std,
        life: AktorLife::UntilDone,
        at_stop,
    }
}

#[test]
fn save_hears_the_stop() {
    let (own, _closed) = own(Duration::MAX);
    let (mut changed, mut newest) = aktor_slot();
    let (save, saved) = mpsc::channel();
    let body = move |stop: AktorStopping| {
        aktor_block_on(stop.stopped());
        while let AktorWait::Ready(drawing) = newest.wait() {
            save.send(drawing).unwrap();
        }
    };
    aktor_thread(&own, thread(AktorAtStop::MustFinish), body, |_| {});

    changed.send(7);
    drop(own);
    assert_eq!(saved.try_recv(), Ok(7));
}

#[test]
fn stopped_during_a_change() {
    let (own, _closed) = own(Duration::MAX);
    let (mut lines, mut newest) = aktor_slot();
    let (save, saved) = mpsc::channel();
    let body = move |_| {
        while let AktorWait::Ready(line) = newest.wait() {
            save.send(line).unwrap();
        }
    };
    let work = aktor_thread(&own, thread(AktorAtStop::MustFinish), body, |_| {});

    lines.change(|line| {
        *line = Some(7);
        drop(work.close_now());
        std::thread::sleep(Duration::from_millis(20));
    });
    drop(own);
    assert_eq!(saved.try_recv(), Ok(7));
}

#[test]
fn nobody_waits_for_stdin() {
    let (own, closed) = own(Duration::MAX);
    let (_stdin, line) = mpsc::channel::<()>();
    let (enter, entered) = mpsc::channel();
    let (tell, went) = mpsc::channel();
    let read = move |_| {
        enter.send(()).unwrap();
        let _ = line.recv();
    };
    let end = move |went| tell.send(went).unwrap();
    aktor_thread(&own, thread(AktorAtStop::CantStop), read, end);

    entered.recv().unwrap();
    drop(own);
    assert!(matches!(went.try_recv(), Ok(AktorWent::StillRunning(_))));
    assert!(closed.try_recv().unwrap().is_ok());
}

#[test]
fn dropped_by_its_own_thread() {
    let (own, closed) = own(Duration::MAX);
    let own = Arc::new(own);
    let (give, last) = mpsc::channel::<Arc<AktorRunner>>();
    let body = move |_| drop(last.recv().unwrap());
    aktor_thread(&own, thread(AktorAtStop::MustFinish), body, |_| {});

    give.send(own).unwrap();
    let closed = closed.recv_timeout(Duration::from_secs(5)).unwrap();
    assert!(closed.is_ok());
}

#[test]
fn dropped_by_what_it_spawned() {
    let (own, closed) = own(Duration::MAX);
    let own = Arc::new(own);
    let (give, last) = tokio::sync::oneshot::channel::<Arc<AktorRunner>>();
    aktor_thread_async(
        &own,
        AktorThreadAsyncSetup {
            name: "keys".into(),
            kind: AktorThreadAsyncKind::Tokio,
            life: AktorLife::UntilDone,
            at_stop: AktorAtStop::MustFinish,
        },
        async |_| {
            tokio::spawn(async { drop(last.await) }).await.unwrap();
            tokio::task::spawn_blocking(|| {}).await.unwrap();
        },
        |_| {},
    );

    assert!(give.send(own).is_ok());
    drop(closed.recv_timeout(Duration::from_secs(5)).unwrap());
}

#[tokio::test]
async fn dropped_in_async_code() {
    let (own, closed) = own(Duration::from_secs(5));
    let setup = AktorThreadSetup {
        life: AktorLife::EndsOwner,
        ..thread(AktorAtStop::MustFinish)
    };
    let body = |stop: AktorStopping| {
        aktor_block_on(stop.stopped());
        Err::<(), _>(std::fmt::Error)
    };
    aktor_thread(&own, setup, body, |_| {});

    drop(own);
    let (_, report) = closed.try_recv().unwrap().unwrap_err();
    assert!(report.contains("DroppedInAsyncCode"), "{report}");
}

#[test]
fn after_is_gone_when_dropped() {
    let (tell, told) = mpsc::channel();
    let late = tell.clone();
    let dropped = aktor_after(Duration::from_millis(1000), move || {
        late.send("dropped").unwrap()
    });
    let _kept = aktor_after(Duration::from_millis(1010), move || {
        tell.send("kept").unwrap()
    });

    drop(dropped);
    assert_eq!(told.recv(), Ok("kept"));
}
