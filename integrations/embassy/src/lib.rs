#![no_std]

#[cfg(test)]
extern crate std;

extern crate alloc;

#[path = "../../squares/board.rs"]
pub mod squares;

use aktor::{message::LocalFuture, *};
use alloc::{rc::Rc, string::String, vec::Vec};
use core::{cell::RefCell, convert::Infallible};
use embassy_executor::Spawner;
use embassy_sync::{blocking_mutex::raw::NoopRawMutex, signal::Signal};
use embassy_time::Timer;
use er::*;

#[cfg(all(test, not(target_os = "none")))]
mod tests;

pub struct Sensor {
    pub readings: Rc<RefCell<Vec<u32>>>,
}

#[derive(Er)]
pub struct SensorError {
    pub value: u32,
}

#[aktor]
pub fn record(sensor: &mut Sensor, value: u32) -> Result<usize, (SensorError, String)> {
    if value == 0 {
        er_bail!(value);
    }

    let mut readings = sensor.readings.borrow_mut();
    readings.push(value);
    Ok(readings.len())
}

#[derive(Er)]
pub struct RecordManyErr {
    pub index: usize,
}

#[aktor]
pub async fn record_many<I: IntoIterator<Item = u32>>(
    sensor: &mut Sensor,
    values: I,
) -> Result<usize, (RecordManyErr, String)> {
    for (index, value) in values.into_iter().enumerate() {
        record(&mut *sensor, value).await.er(index)?;
    }

    Ok(sensor.readings.borrow().len())
}

#[derive(Er)]
pub struct HoldErr;

#[aktor]
pub async fn hold(
    sensor: &mut Sensor,
    started: Rc<Signal<NoopRawMutex, ()>>,
    release: Rc<Signal<NoopRawMutex, ()>>,
) -> Result<usize, (HoldErr, String)> {
    started.signal(());
    release.wait().await;
    Timer::after_millis(1).await;

    record(sensor, 1).await.er(()).er_split()
}

// A late wake from another core can keep the previous driver's slot busy.
#[embassy_executor::task(pool_size = 2)]
pub async fn setup_driver(driver: LocalFuture<'static, ()>) {
    driver.await;
}

#[derive(Er)]
struct SpawnDriverErr;
fn spawn_driver(
    spawner: Spawner,
    driver: LocalFuture<'static, ()>,
) -> Result<(), (SpawnDriverErr, String)> {
    spawner.spawn(setup_driver(driver).er(())?);
    Ok(())
}

pub fn sensor_setup() -> impl embassy::AktorDefinition<AktorEmbassy<Sensor>> {
    AktorNew {
        name: "sensor".into(),
        kind: AktorKind::EmbassyLocal,
        start: AktorStart::Ready(async || Sensor {
            readings: Rc::default(),
        }),
        end: (),
    }
}

pub fn shared_sensor_setup() -> impl embassy::AktorDefinition<AktorCrossCore<Sensor>> {
    AktorNew {
        name: "shared sensor".into(),
        kind: AktorKind::EmbassyCrossCore,
        start: AktorStart::Ready(async || Sensor {
            readings: Rc::default(),
        }),
        end: (),
    }
}

pub struct Sensors {
    pub sensor: AktorEmbassy<Sensor>,
    pub shared: AktorCrossCore<Sensor>,
}

pub async fn boot(app: &embassy::AktorStarting) -> Result<Sensors, Infallible> {
    let sensor = app.start(sensor_setup(), ()).await;
    let shared = app.start(shared_sensor_setup(), ()).await;

    Ok(Sensors { sensor, shared })
}
