#[cfg(feature = "page")]
pub mod page;
#[cfg(feature = "worker")]
mod server;

use crate::preferences::Connection;
use aktor::*;
use er::*;
#[cfg(feature = "worker")]
use std::rc::Rc;
use wasm_bindgen::prelude::*;

#[derive(Er, AktorData, serde::Serialize)]
pub enum DatabaseError {
    Busy,
    Open,
}

#[derive(AktorData)]
pub struct Opened {
    volume: Option<String>,
}

struct Database;
impl AktorWorkerContract for Database {
    type State = Connection;
    type Role = ();
    type Config = ();
    type Ready = Opened;
    type StartError = DatabaseError;
}

#[aktor(worker)]
async fn occupy(_: &Connection, millis: u32) -> (f64, f64) {
    let start = js_sys::Date::now();
    let until = start + f64::from(millis);

    while js_sys::Date::now() < until {
        std::hint::spin_loop();
    }

    (start, js_sys::Date::now())
}

#[aktor(worker)]
async fn hold(_: &Connection) {
    wasm_bindgen_futures::JsFuture::from(server::hold_sqlite())
        .await
        .unwrap();
}

#[aktor(worker)]
async fn until_closing(_: &Connection) {
    aktor_stopping().stopped().await;
}

#[aktor(worker)]
async fn pause(db: &Connection, millis: u32) -> u32 {
    server::timer(db, Rc::new(millis)).await
}
