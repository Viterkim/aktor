use crate::{
    AktorApp, AktorAppSetup, AktorAtDrop, AktorAtStop, AktorLimit, AktorOnClose, AktorOwner,
    AktorProcess, AktorReturn, AktorRunner, AktorRunnerSetup, AktorTaskSetup, AktorWaited,
    AktorWork, aktor_app, aktor_block_for, aktor_block_on, aktor_runner, aktor_task,
};
use std::{
    future::pending,
    sync::{Arc, mpsc},
    time::Duration,
};

const LIMIT: Duration = Duration::from_secs(5);

fn one_worker() -> AktorApp {
    let app = aktor_app(AktorAppSetup {
        grace: AktorLimit::For(LIMIT),
        process: AktorProcess::KeepRunning,
        on_failure: Box::new(|_| {}),
        on_close: Box::new(|_| {}),
    });
    app.owner().control.lock().workers.limit = 1;
    app
}

fn waiting_pump(runner: &AktorRunner) -> AktorWork {
    let setup: AktorTaskSetup = AktorTaskSetup {
        at_stop: AktorAtStop::MustStart,
        .."pump".into()
    };
    let (started, ready) = mpsc::channel();
    let pump = aktor_task(
        runner,
        setup,
        async move |stop| {
            started.send(()).unwrap();
            stop.stopped().await;
        },
        AktorReturn,
    );

    ready.recv_timeout(LIMIT).unwrap();
    pump
}

#[test]
fn drop_beside_pending_task() {
    let (notify, closed) = mpsc::channel();
    let runner = Arc::new(aktor_runner(AktorRunnerSetup::Alone {
        grace: AktorLimit::Wait,
        at_drop: AktorAtDrop::Wait,
        on_close: Box::new(move |report| notify.send(report).unwrap()),
    }));
    runner.owner().control.lock().workers.limit = 1;

    let (give, take) = tokio::sync::oneshot::channel();
    aktor_task(&runner, "waiting", |_| pending::<()>(), |_| {});
    aktor_task(
        &runner,
        "last owner",
        async move |_| drop(take.await),
        |_| {},
    );

    give.send(runner).unwrap();
    closed.recv_timeout(LIMIT).unwrap().unwrap();
}

#[test]
fn close_pump_beside_stalled_task() {
    let runner = aktor_runner(AktorRunnerSetup::Alone {
        grace: AktorLimit::Wait,
        at_drop: AktorAtDrop::DontWait,
        on_close: Box::new(|_| {}),
    });
    runner.owner().control.lock().workers.limit = 1;

    let mut pump = waiting_pump(&runner);

    let sort: AktorTaskSetup = AktorTaskSetup {
        at_stop: AktorAtStop::CantStop,
        .."sort".into()
    };
    let (release, blocked) = mpsc::channel::<()>();
    let (started, ready) = mpsc::channel();
    aktor_task(
        &runner,
        sort,
        async move |_| {
            started.send(()).unwrap();
            let _ = blocked.recv_timeout(LIMIT * 2);
        },
        |_| {},
    );
    ready.recv_timeout(LIMIT).unwrap();

    let closed = aktor_block_for(LIMIT, runner.close_now());
    let answer = pump.answer.try_take();
    drop(release);

    assert_eq!(closed, AktorWaited::Ready(Ok(())));
    assert_eq!(answer, Some(Ok(())));
}

#[test]
fn close_runner_beside_app_scan() {
    let app = one_worker();
    let runner = aktor_runner(AktorRunnerSetup::InApp {
        app: &app,
        on_close: AktorOnClose::Return,
    });
    let _pump = waiting_pump(&runner);

    let (release, blocked) = mpsc::channel::<()>();
    let (started, ready) = mpsc::channel();
    aktor_task(
        &app,
        "scan",
        move |_| {
            started.send(()).unwrap();
            let _ = blocked.recv_timeout(LIMIT * 2);
        },
        |_| {},
    );
    ready.recv_timeout(LIMIT).unwrap();

    let closed = aktor_block_for(LIMIT / 2, runner.close_now());
    drop(release);

    assert_eq!(closed, AktorWaited::Ready(Ok(())));
    aktor_block_on(app.close_now()).unwrap();
}

fn read() -> AktorTaskSetup {
    AktorTaskSetup {
        at_stop: AktorAtStop::CantStop,
        .."read".into()
    }
}

fn stuck_read(app: &AktorApp) -> (AktorWork, mpsc::Sender<()>) {
    let (release, blocked) = mpsc::channel::<()>();
    let (started, ready) = mpsc::channel();
    let stuck = aktor_task(
        app,
        read(),
        async move |_| {
            started.send(()).unwrap();
            let _ = blocked.recv_timeout(LIMIT * 2);
        },
        AktorReturn,
    );

    ready.recv_timeout(LIMIT).unwrap();
    (stuck, release)
}

#[test]
fn resume_during_read() {
    let app = one_worker();
    let (started, ready) = mpsc::channel();
    let (reply, waiting) = tokio::sync::oneshot::channel::<()>();
    let task = aktor_task(
        &app,
        read(),
        async move |_| {
            started.send(()).unwrap();
            let _ = waiting.await;
        },
        AktorReturn,
    );
    ready.recv_timeout(LIMIT).unwrap();

    let (_stuck, release) = stuck_read(&app);
    reply.send(()).unwrap();
    let answer = aktor_block_for(LIMIT, task.answer);
    drop(release);

    assert_eq!(answer, AktorWaited::Ready(Ok(())));
    aktor_block_on(app.close_now()).unwrap();
}

#[test]
fn replace_abandoned_worker() {
    let app = one_worker();
    let (stuck, release) = stuck_read(&app);
    stuck.answer.stop();

    let next = aktor_task(&app, read(), async |_| (), AktorReturn);
    let answer = aktor_block_for(LIMIT, next.answer);
    drop(release);

    assert_eq!(answer, AktorWaited::Ready(Ok(())));
    aktor_block_on(app.close_now()).unwrap();
}

#[test]
#[cfg(panic = "unwind")]
fn resume_after_panic() {
    let app = one_worker();
    let (release, wait) = tokio::sync::oneshot::channel::<()>();
    let (started, ready) = mpsc::channel();
    let pending = aktor_task(
        &app,
        "waiting",
        async move |_| {
            started.send(()).unwrap();
            let _ = wait.await;
        },
        AktorReturn,
    );
    ready.recv_timeout(LIMIT).unwrap();

    let failed = aktor_task(
        &app,
        "panic",
        async |_| -> () { panic!("broken") },
        AktorReturn,
    );
    let _ = aktor_block_on(failed.answer);
    release.send(()).unwrap();

    assert_eq!(
        aktor_block_for(LIMIT, pending.answer),
        AktorWaited::Ready(Ok(()))
    );
    aktor_block_on(app.close_now()).unwrap();
}
