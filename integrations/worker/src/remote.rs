#[cfg(feature = "page")]
mod page;
#[cfg(feature = "worker")]
pub mod server;

use aktor::*;
use er::*;
use std::time::Duration;
#[cfg(feature = "worker")]
use std::{cell::Cell, rc::Rc};
use wasm_bindgen::prelude::*;

#[derive(Clone, Pak)]
struct Config {
    initial: u32,
    fail_start: bool,
    fail_end: bool,
    setup_delay: u32,
}

#[aktor(worker)]
struct Counter {
    value: Rc<Cell<u32>>,
    before: usize,
    after: usize,
    turns: usize,
    interval: bool,
    fail_end: bool,
}
impl AktorWebWorkerContract for Counter {
    type Config = Config;
    type Start = AktorWebWorkerStart::TryOpened<u32, CounterErr>;
}

#[aktor(worker)]
struct Unserved;
impl AktorWebWorkerContract for Unserved {
    type Config = ();
    type Start = AktorWebWorkerStart::Ready;

    const SERVED: bool = false;
}

// checks/browser.sh looks for this text in the worker and fails when it's there.
#[aktor(worker)]
async fn unserved(_: &Unserved) -> String {
    "body of a worker nobody serves".into()
}

#[aktor(worker)]
fn add(counter: &mut Counter, by: u32) -> Result<u32, bool> {
    if by == 0 {
        return Err(false);
    }

    counter.value.set(counter.value.get() + by);
    Ok(counter.value.get())
}

#[aktor(worker)]
fn inspect(counter: &Counter) -> (u32, usize, usize) {
    (counter.value.get(), counter.before, counter.after)
}

// pakke packs a list of the same bytes into a few bytes.
fn noise(seed: u32, size: u32) -> Vec<u8> {
    (0..size)
        .map(|index| (index.wrapping_mul(index) ^ seed) as u8)
        .collect()
}

// Too short on purpose, a `max_len` doesn't count between a page and its worker.
#[derive(Debug, Clone, PartialEq, Eq, Pak)]
struct Buffer {
    #[pak(max_len = 4)]
    data: Vec<u8>,
}

#[aktor(worker, remote)]
async fn echo(_: &Counter, buffer: Buffer) -> Buffer {
    buffer
}

#[aktor(worker)]
async fn bytes(counter: &Counter, size: u32) -> Vec<u8> {
    noise(counter.value.get(), size)
}

#[aktor(worker)]
async fn checksum(_: &Counter, buffer: Buffer) -> u64 {
    buffer.data.iter().map(|byte| *byte as u64).sum()
}

#[aktor(worker)]
async fn wait(counter: &mut Counter, millis: u32) -> u32 {
    gloo_timers::future::TimeoutFuture::new(millis).await;
    counter.value.set(counter.value.get() + 1);
    counter.value.get()
}

#[derive(Er, Pak)]
enum CounterErr {
    SetupErr { count: u32 },
    CloseErr { count: u32 },
}
