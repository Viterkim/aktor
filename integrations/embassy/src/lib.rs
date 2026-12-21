#![no_std]

#[cfg(test)]
extern crate std;

extern crate alloc;

use aktor::*;
use alloc::{rc::Rc, string::String, vec::Vec};
use core::{cell::RefCell, convert::Infallible};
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

// Another thread can wake a closed group's driver at the last moment. Embassy
// keeps that slot busy a bit longer, so the next group needs a second one.
#[embassy_executor::task(pool_size = 2)]
pub async fn setup_driver(driver: aktor::message::LocalFuture<'static, ()>) {
    driver.await;
}

pub fn sensor_setup() -> impl embassy::AktorDefinition<AktorEmbassy<Sensor>> {
    AktorNew {
        name: "sensor".into(),
        kind: AktorKind::EmbassyLocal,
        start: AktorStart::Ready(async || Sensor {
            readings: Rc::new(RefCell::new(Vec::new())),
        }),
        end: (),
    }
}

pub fn shared_sensor_setup() -> impl embassy::AktorDefinition<AktorCrossCore<Sensor>> {
    AktorNew {
        name: "shared sensor".into(),
        kind: AktorKind::EmbassyCrossCore,
        start: AktorStart::Ready(async || Sensor {
            readings: Rc::new(RefCell::new(Vec::new())),
        }),
        end: (),
    }
}

pub struct Sensors {
    pub sensor: AktorEmbassy<Sensor>,
    pub shared: AktorCrossCore<Sensor>,
}

pub async fn boot(app: &embassy::AktorMainStarting) -> Result<Sensors, Infallible> {
    let sensor = app.start(sensor_setup(), ()).await;
    let shared = app.start(shared_sensor_setup(), ()).await;

    Ok(Sensors { sensor, shared })
}
