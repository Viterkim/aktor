extern crate alloc;

use super::{App, Loop, MeterHandle};
use aktor::*;
use alloc::vec;
use core::{future::pending, time::Duration};
use er::*;
use futures_util::future::select_all;

pub struct Meter(pub u64);

#[aktor]
fn record(meter: &mut Meter, squared: u64) {
    meter.0 += squared;
}

#[aktor]
fn total(meter: &Meter) -> u64 {
    meter.0
}

fn square(value: u64) -> u64 {
    value * value
}

async fn delayed_square(value: u64) -> u64 {
    aktor_delay(Duration::from_millis(5)).await;
    square(value)
}

#[derive(Er)]
pub struct RunErr {
    pub msg: &'static str,
}

async fn process(
    app: App,
    meter: MeterHandle,
    mut progress: AktorLatestWriter<u64>,
) -> ErResult<(), RunErr> {
    let (release, mut gate) = aktor_latest();
    let (mut started, mut waiting) = aktor_latest();
    let first = aktor_task(
        &app,
        "slow square",
        async move |_| {
            let _ = started.send(());
            let _ = gate.next().await;
            AktorDone(delayed_square(1).await)
        },
        AktorReturn,
    );
    if waiting.next().await != AktorWait::Ready(()) {
        er_bail!("first square never started");
    }

    let mut jobs = vec![first.answer];
    let mut values = 2..=1000;
    let mut release = Some(release);
    let mut second = false;
    let mut fifth = false;

    for done in 1..=1000 {
        while jobs.len() < 4 {
            let Some(value) = values.next() else { break };
            let task = aktor_task(
                &app,
                "square",
                move |_| AktorDone(square(value)),
                AktorReturn,
            );
            jobs.push(task.answer);
        }

        let (answer, _, remaining) = select_all(jobs).await;
        jobs = remaining;
        let squared = answer.er("square failed")?;

        second |= squared == square(2);
        fifth |= squared == square(5);
        if squared == square(1) && !(second && fifth) {
            er_bail!("first square finished before 2 and 5");
        }
        if second
            && fifth
            && let Some(mut signal) = release.take()
        {
            let _ = signal.send(());
        }

        record(&meter, squared).await;
        let _ = progress.send(done);
    }

    Ok(())
}

pub async fn run(app: &App, meter: &MeterHandle) -> ErResult<(), RunErr> {
    let (progress, mut updates) = aktor_latest();
    let plan = aktor_task(
        app,
        AktorTaskSetup::new("plan", Loop),
        async move |_| {
            while let AktorWait::Ready(done) = updates.next().await {
                if done == 1000 {
                    return AktorDone(true);
                }
            }

            AktorDone(false)
        },
        AktorReturn,
    );

    let owner = app.clone();
    let writer = meter.clone();
    let work = aktor_task(
        app,
        AktorTaskSetup::new("process", Loop),
        move |_| process(owner, writer, progress),
        AktorReturn,
    );

    work.answer.await.er("processing failed")?;
    if !plan.answer.await.er("planning failed")? {
        er_bail!("progress stopped early");
    }

    if total(meter).await != 333_833_500 {
        er_bail!("wrong sum of the first thousand squares");
    }

    stop_wait(app).await
}

async fn stop_wait(app: &App) -> ErResult<(), RunErr> {
    let (mut started, mut waiting) = aktor_latest();
    let task = aktor_task(
        app,
        "unwanted wait",
        async move |_| {
            let _ = started.send(());
            pending::<()>().await;
        },
        AktorReturn,
    );

    if waiting.next().await != AktorWait::Ready(()) {
        er_bail!("wait never started");
    }

    task.answer.stop();
    match aktor_wait_for(Duration::from_millis(900), task.answer).await {
        AktorWaited::Ready(Err((AktorWentError::Stopped, _))) => Ok(()),
        _ => er_bail!("could not stop a pending task"),
    }
}
