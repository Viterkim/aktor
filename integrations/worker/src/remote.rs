#[cfg(feature = "page")]
mod page;
#[cfg(feature = "worker")]
mod server;

use aktor::*;
use er::*;
use std::time::Duration;
#[cfg(feature = "worker")]
use std::{cell::Cell, rc::Rc};
use wasm_bindgen::prelude::*;

#[derive(Clone, AktorData)]
struct Config {
    initial: u32,
    fail_start: bool,
    fail_end: bool,
    setup_delay: u32,
}

#[cfg(feature = "worker")]
struct Counter {
    value: Rc<Cell<u32>>,
    before: usize,
    after: usize,
    interval: bool,
}
#[cfg(not(feature = "worker"))]
enum Counter {}
impl AktorWorkerContract for Counter {
    type State = Self;
    type Role = ();
    type Config = Config;
    type Ready = u32;
    type StartError = CounterErr;
}

#[aktor(worker, latest)]
async fn add(counter: &mut Counter, by: u32) -> Result<u32, bool> {
    if by == 0 {
        return Err(false);
    }

    counter.value.set(counter.value.get() + by);
    Ok(counter.value.get())
}

#[aktor(worker)]
async fn inspect(counter: &Counter) -> (u32, usize, usize) {
    (counter.value.get(), counter.before, counter.after)
}

#[derive(Debug, Clone, PartialEq, Eq, AktorData)]
struct Buffer {
    data: Vec<u8>,
}

#[aktor(worker, latest)]
async fn echo(_: &Counter, buffer: Buffer) -> Buffer {
    buffer
}

#[derive(AktorData, Debug, Clone, PartialEq, Eq)]
struct DataBuffer {
    data: Vec<u8>,
    #[aktor(skip)]
    cache: String,
}

#[derive(AktorData, Clone, PartialEq)]
struct Packed {
    flags: Vec<bool>,
    values: Vec<f64>,
    bytes: [u8; 16],
    switches: [bool; 9],
}

#[aktor(worker)]
async fn packed(_: &Counter, value: Packed) -> Packed {
    value
}

#[aktor(worker, latest)]
async fn echo_data(_: &Counter, mut buffer: DataBuffer) -> Result<DataBuffer, String> {
    if !buffer.cache.is_empty() {
        return Err("local cache crossed the worker boundary".into());
    }

    buffer.cache = "worker cache".into();
    Ok(buffer)
}

#[aktor(worker, latest)]
async fn bytes(counter: &Counter, size: u32) -> Vec<u8> {
    vec![counter.value.get() as u8; size as usize]
}

#[aktor(worker)]
async fn checksum_data(_: &Counter, buffer: DataBuffer) -> u64 {
    buffer.data.iter().map(|byte| *byte as u64).sum()
}

#[aktor(worker)]
async fn wait(counter: &mut Counter, millis: u32) -> u32 {
    gloo_timers::future::TimeoutFuture::new(millis).await;
    counter.value.set(counter.value.get() + 1);
    counter.value.get()
}

#[derive(Er, AktorData)]
enum CounterErr {
    SetupErr { count: u32 },
    CloseErr { count: u32 },
}
