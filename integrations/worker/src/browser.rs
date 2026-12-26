#[cfg(feature = "page")]
pub mod page;
#[cfg(feature = "worker")]
mod server;

use crate::preferences::Store;
use aktor::*;
use er::*;
#[cfg(feature = "worker")]
use std::rc::Rc;
use wasm_bindgen::prelude::*;

#[aktor(worker)]
async fn hold(_: &Store) {
    wasm_bindgen_futures::JsFuture::from(server::hold_sqlite())
        .await
        .unwrap();
}

#[aktor(worker)]
async fn until_closing(_: &Store) {
    aktor_stopping().stopped().await;
}

#[aktor(worker)]
async fn pause(store: &Store, millis: u32) -> u32 {
    server::timer(store, Rc::new(millis)).await
}
