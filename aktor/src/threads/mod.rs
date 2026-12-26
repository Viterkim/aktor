pub mod audio;
mod hosts;
mod impls;
mod runtime;
mod sleep;
mod ticket;

pub(crate) use hosts::Host;
#[cfg(panic = "unwind")]
pub(crate) use impls::catch_thrown;
pub(crate) use impls::{
    any_crashed, catch_trap, drives, is_beside, launch, lives_here, on_page, started_here, trap_in,
};
pub(crate) use runtime::record_panic;
pub use ticket::{AktorTicket, AktorTicketError, aktor_ticket};

use crate::{
    group::{Driven, WeakKill},
    js::JsData,
    lock,
    message::LocalFuture,
    work::Work,
};
use alloc::{boxed::Box, collections::BTreeMap, rc::Rc, vec::Vec};
use core::{
    cell::Cell,
    sync::atomic::{AtomicBool, AtomicI32, AtomicU32, Ordering},
};
use std::{
    panic::AssertUnwindSafe,
    sync::{Arc, Weak},
};
use wasm_bindgen::prelude::*;

/// Whoever takes the parts out decides how the job ends.
pub(crate) struct Job {
    pub name: String,
    pub app: Option<WeakKill>,
    pub work: Option<Arc<Work>>,
    pub place: Place,
    pub given: AtomicBool,
    pub parts: lock::Mutex<Option<Parts>>,
}

#[derive(Clone, Copy)]
pub(crate) enum Place {
    Own,
    Shared(usize),
}

pub(crate) struct Parts {
    pub run: Body,
    /// Never runs on the worker that should've done it.
    pub lost: Tell,
}

type Body = Box<dyn FnOnce() -> LocalFuture<'static, Finish> + Send>;
/// Gets the body too when that never ran, because dropping it can panic.
type Tell = Box<dyn FnOnce(Lost, Option<Body>) + Send>;

/// Runs `end`, then the closure it gets, and only then tells that it's over. So whoever hears it can have the worker,
/// and nobody has to wait for somebody else's `end`.
pub(crate) type Finish = Box<dyn FnOnce(Box<dyn FnOnce(LeftThere)>)>;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum LeftThere {
    Nothing,
    /// It returned an error. An import that failed stays failed in there, but for other tasks that's fine.
    Failed,
    Broken,
}

#[derive(Clone)]
pub(crate) enum Lost {
    Unstarted,
    NoWorker(JsData),
    Trapped(JsData),
}

pub(crate) struct Seat {
    pub id: u32,
    app: Option<WeakKill>,
    sleeper: Sleeper,
    desk: lock::Mutex<Desk>,
}
pub(crate) type SharedSeat = Arc<Seat>;

#[derive(Default)]
struct Desk {
    takes: bool,
    next: Option<Arc<Job>>,
    doing: Option<Tell>,
    leave: bool,
}

/// When the worker that asked dies before another one has the job, the page ends it.
pub(crate) struct Asked(u32);

struct StartedHere {
    thread: u32,
    /// When this one is through, somebody else has the handle by now.
    starter: Option<Weak<Work>>,
    work: Weak<Work>,
}

pub(crate) struct Blocking(());

pub(crate) struct Drives(u32);

pub(crate) struct Sleeper {
    index: u32,
    armed: AtomicBool,
}

type OnOpen = Closure<dyn Fn(u32)>;
type OnDied = Closure<dyn Fn(u32, JsValue, bool)>;

static SEATS: lock::Mutex<BTreeMap<u32, Arc<Seat>>> = lock::Mutex::new(BTreeMap::new());
/// By the thread that asked, the page is 0.
static ASKED: lock::Mutex<BTreeMap<u32, (u32, Arc<Job>)>> = lock::Mutex::new(BTreeMap::new());
/// Apps and runners that were started on a worker. When it traps the page takes them over.
static DRIVEN: lock::Mutex<BTreeMap<u32, (u32, Driven)>> = lock::Mutex::new(BTreeMap::new());
/// Works that were started on a worker. On desktop a crash drops their handles, a trap never does.
static STARTED: lock::Mutex<Vec<StartedHere>> = lock::Mutex::new(Vec::new());
/// `BrowserLocal` works on a worker. They die with it.
static LOCAL: lock::Mutex<Vec<(u32, Arc<Work>)>> = lock::Mutex::new(Vec::new());
static NEXT: AtomicU32 = AtomicU32::new(1);
/// Our JS uses these too. The first says who's on wasm-bindgen's temporary stack, the second counts crashed threads.
static WITH_JS: [AtomicI32; 2] = [const { AtomicI32::new(0) }; 2];

thread_local! {
    static BESIDE: Cell<bool> = const { Cell::new(false) };
    static PAGE: (OnOpen, OnDied) = impls::page();
}

/// What a page without shared memory says. `integrations/threads/build.sh` has the same ones.
const BUILD: &str = "RUSTC_BOOTSTRAP=1 RUSTFLAGS='-C panic=unwind -Zllvm-target-feature=+atomics -C link-arg=--shared-memory -C link-arg=--import-memory -C link-arg=--max-memory=1073741824 -C link-arg=--export=__wasm_init_tls -C link-arg=--export=__tls_size -C link-arg=--export=__tls_align -C link-arg=--export=__tls_base' cargo build -Zbuild-std=std,panic_unwind --target wasm32-unknown-unknown (or with panic=abort and panic_abort)";

fn browser_program() -> String {
    runtime::MODULE_URL.with(runtime::program)
}

#[wasm_bindgen]
#[doc(hidden)]
pub async fn __aktor_thread_run(id: u32) {
    // wasm-bindgen wants the whole future to be UnwindSafe. Nobody touches the seat again when a panic gets this far.
    let run = async move {
        if let Some(seat) = impls::seat(id) {
            seat.run().await;
        }
    };
    AssertUnwindSafe(run).await;
}

#[wasm_bindgen]
#[doc(hidden)]
pub fn __aktor_thread_rest(id: u32) {
    if let Some(seat) = impls::seat(id) {
        seat.rest();
    }
}

#[wasm_bindgen]
#[doc(hidden)]
pub fn __aktor_thread_panicking() -> bool {
    std::thread::panicking()
}

/// When a task panics, the ones behind it in wasm-bindgen's queue sit there until somebody spawns again.
#[wasm_bindgen]
#[doc(hidden)]
pub fn __aktor_thread_nudge() {
    wasm_bindgen_futures::spawn_local(async {});
}

/// The last body left something running on this worker, so the next one goes to another worker.
#[wasm_bindgen]
#[doc(hidden)]
pub fn __aktor_thread_withdraw(id: u32) {
    if let Some(seat) = impls::seat(id) {
        seat.withdraw();
    }
}

#[wasm_bindgen]
#[doc(hidden)]
pub fn __aktor_thread_next(id: u32) -> bool {
    impls::seat(id).is_some_and(|seat| seat.next())
}
