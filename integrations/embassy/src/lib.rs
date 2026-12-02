#![no_std]

#[cfg(test)]
extern crate std;

extern crate alloc;

use aktor::*;
use alloc::{rc::Rc, string::String, vec::Vec};
use core::cell::RefCell;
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

#[aktor(latest)]
pub async fn record(sensor: &mut Sensor, value: u32) -> Result<usize, (SensorError, String)> {
    if value == 0 {
        er_bail!(value);
    }

    sensor.readings.borrow_mut().push(value);

    Ok(sensor.readings.borrow().len())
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

#[aktor(latest)]
pub async fn hold(
    sensor: &mut Sensor,
    started: Rc<Signal<NoopRawMutex, ()>>,
    release: Rc<Signal<NoopRawMutex, ()>>,
) -> Result<usize, (HoldErr, String)> {
    let readings = sensor.readings.clone();

    started.signal(());
    release.wait().await;
    Timer::after_millis(1).await;

    record(sensor, 1).await.er(())?;

    let count = readings.borrow().len();

    Ok(count)
}

#[aktor::aktor(latest)]
pub async fn local_search(_: &Sensor, text: impl AsRef<str>) -> alloc::string::String {
    text.as_ref().into()
}

#[embassy_executor::task(pool_size = 2)]
async fn setup_driver(driver: aktor::message::LocalFuture<'static, ()>) {
    driver.await;
}

#[derive(Er)]
struct SpawnDriverErr;

pub fn sensor_setup(
    spawner: embassy_executor::Spawner,
) -> impl aktor::embassy::AktorDefinition<aktor::embassy::Handle<Sensor, ()>> {
    AktorNew {
        name: "sensor".into(),
        kind: AktorKind::EmbassyLocal(move |future| {
            let task = setup_driver(future).er(())?;

            spawner.spawn(task);
            Ok::<(), (SpawnDriverErr, String)>(())
        }),
        start: AktorStart::Ready(async || Sensor {
            readings: Rc::new(RefCell::new(Vec::new())),
        }),
        end: (),
        hooks: AktorHooks::NONE,
        capacity: 32,
    }
}

pub fn shared_sensor_setup(
    spawner: embassy_executor::Spawner,
) -> impl aktor::embassy::AktorDefinition<aktor::cross_core::Handle<Sensor>> {
    AktorNew {
        name: "shared sensor".into(),
        kind: AktorKind::EmbassyCrossCore(move |future| {
            let task = setup_driver(future).er(())?;

            spawner.spawn(task);
            Ok::<(), (SpawnDriverErr, String)>(())
        }),
        start: AktorStart::Ready(async || Sensor {
            readings: Rc::new(RefCell::new(Vec::new())),
        }),
        end: (),
        hooks: AktorHooks::NONE,
        capacity: 1,
    }
}
