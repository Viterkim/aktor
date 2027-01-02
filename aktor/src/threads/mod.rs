pub mod audio;
mod crash;
mod hosts;
mod impls;
mod runtime;
mod sleep;
mod ticket;

pub(crate) use crash::Crash;
pub(crate) use hosts::Host;
#[cfg(panic = "unwind")]
pub(crate) use impls::catch_thrown;
pub(crate) use impls::{
    any_crashed, catch_trap, launch, on_page, track_group, track_local_work, track_start, trap_in,
};
pub(crate) use runtime::{record_panic, thread as current_thread};
pub use ticket::{AktorTicket, AktorTicketError, aktor_ticket};

use crate::{group::WeakKill, js::JsData, lock, message::LocalFuture, work::Work};
use alloc::{boxed::Box, collections::BTreeMap, rc::Rc, vec::Vec};
use core::sync::atomic::{AtomicBool, AtomicI32, AtomicU32, Ordering};
use std::{
    panic::AssertUnwindSafe,
    sync::{Arc, Weak},
};
use wasm_bindgen::prelude::*;

pub(crate) struct Job {
    pub name: String,
    pub app: Option<WeakKill>,
    pub work: Option<Arc<Work>>,
    pub place: Place,
    pub assigned: AtomicBool,
    pub parts: lock::Mutex<Option<Parts>>,
}

#[derive(Clone, Copy)]
pub(crate) enum Place {
    Own,
    Shared(usize),
    Task,
}

pub(crate) struct Parts {
    pub run: Body,
    pub lost: OnLost,
}

type Body = Box<dyn FnOnce() -> LocalFuture<'static, Finish> + Send>;
type OnLost = Box<dyn FnOnce(Lost, Option<Body>) + Send>;

pub(crate) type Finish = Box<dyn FnOnce(Box<dyn FnOnce(WorkerStatus)>)>;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum WorkerStatus {
    Reusable,
    Failed,
    Broken,
}

#[derive(Clone)]
pub(crate) enum Lost {
    Unstarted,
    NoWorker(JsData),
    Trapped(Arc<Crash>),
}

pub(crate) struct Worker {
    pub id: u32,
    app: Option<WeakKill>,
    sleeper: Sleeper,
    state: lock::Mutex<WorkerState>,
}
pub(crate) type SharedWorker = Arc<Worker>;

#[derive(Default)]
struct WorkerState {
    idle: bool,
    next: Option<Arc<Job>>,
    on_lost: Option<OnLost>,
    active: Option<Active>,
    closing: bool,
}

enum Active {
    Task(Arc<Work>),
    Host(Arc<Host>),
}

pub(crate) struct PendingJob(u32);

struct Request {
    thread: u32,
    job: Arc<Job>,
    requeue: bool,
}

struct WorkStart {
    thread: u32,
    starter: Option<Weak<Work>>,
    work: Weak<Work>,
}

pub(crate) struct GroupRegistration(u32);

pub(crate) struct Sleeper {
    index: u32,
    armed: AtomicBool,
}

type OnJob = Closure<dyn Fn(u32)>;
type OnCrash = Closure<dyn Fn(u32, JsValue, bool)>;

static WORKERS: lock::Mutex<BTreeMap<u32, SharedWorker>> = lock::Mutex::new(BTreeMap::new());
static PENDING_JOBS: lock::Mutex<BTreeMap<u32, Request>> = lock::Mutex::new(BTreeMap::new());
static TRACKED_GROUPS: lock::Mutex<BTreeMap<u32, (u32, WeakKill)>> =
    lock::Mutex::new(BTreeMap::new());
static STARTED: lock::Mutex<Vec<WorkStart>> = lock::Mutex::new(Vec::new());
static LOCAL: lock::Mutex<Vec<(u32, Arc<Work>)>> = lock::Mutex::new(Vec::new());
static NEXT: AtomicU32 = AtomicU32::new(1);
// JS uses index 0 for wasm-bindgen's temporary stack lock and 1 for the crash count.
static WITH_JS: [AtomicI32; 2] = [const { AtomicI32::new(0) }; 2];

thread_local! {
    static PAGE: (OnJob, OnCrash) = impls::page();
}

// Keep these flags in sync with `integrations/threads/build.sh`.
const BUILD: &str = "RUSTC_BOOTSTRAP=1 RUSTFLAGS='-C panic=unwind -Zllvm-target-feature=+atomics -C link-arg=--shared-memory -C link-arg=--import-memory -C link-arg=--max-memory=1073741824 -C link-arg=--export=__wasm_init_tls -C link-arg=--export=__tls_size -C link-arg=--export=__tls_align -C link-arg=--export=__tls_base' cargo build -Zbuild-std=std,panic_unwind --target wasm32-unknown-unknown (or with panic=abort and panic_abort)";

fn browser_program() -> String {
    runtime::MODULE_URL.with(runtime::program)
}

#[wasm_bindgen]
#[doc(hidden)]
pub async fn __aktor_thread_run(id: u32) {
    let run = async move {
        if let Some(worker) = impls::worker(id) {
            worker.run().await;
        }
    };
    AssertUnwindSafe(run).await;
}

#[wasm_bindgen]
#[doc(hidden)]
pub fn __aktor_thread_rest(id: u32) {
    if let Some(worker) = impls::worker(id) {
        worker.mark_idle();
    }
}

#[wasm_bindgen]
#[doc(hidden)]
pub fn __aktor_thread_panicking() -> bool {
    std::thread::panicking()
}

// A panic stalls wasm-bindgen's task queue until the next spawn.
#[wasm_bindgen]
#[doc(hidden)]
pub fn __aktor_thread_nudge() {
    wasm_bindgen_futures::spawn_local(async {});
}

#[wasm_bindgen]
#[doc(hidden)]
pub fn __aktor_thread_withdraw(id: u32) {
    if let Some(worker) = impls::worker(id) {
        worker.withdraw();
    }
}

#[wasm_bindgen]
#[doc(hidden)]
pub fn __aktor_thread_next(id: u32) -> bool {
    impls::worker(id).is_some_and(|worker| worker.wait_for_job())
}
