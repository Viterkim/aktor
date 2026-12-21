pub mod audio;
mod hand_over;
mod impls;
mod runtime;
mod sleep;

pub use hand_over::AktorHandOver;

use crate::{cross_core::event::Event, js::JsData, lock, message::LocalFuture};
use alloc::{boxed::Box, collections::BTreeMap, rc::Rc};
use core::{
    cell::RefCell,
    convert::Infallible,
    future::poll_fn,
    marker::PhantomData,
    pin::pin,
    sync::atomic::{AtomicBool, AtomicI32, AtomicU32, Ordering},
};
use er::*;
use futures_util::future::{AbortHandle, Abortable};
use portable_atomic_util::Arc;
use runtime::Thread;
use std::{panic, sync::Once};
use wasm_bindgen::prelude::*;
use wasm_bindgen_futures::{JsFuture, spawn_local};

pub struct AktorBrowserThread<E, H, F>
where
    F: FnOnce(Result<(), (AktorThreadError<E>, String)>),
{
    pub name: String,
    pub hand_over: H,
    pub body: AktorThreadBody<E, H>,
    /// You get one callback where you started the worker, even after `close_now()` or dropping the owner.
    /// An `Err` from either start call means no callback.
    /// You get the first failure right away and any later ones go to the console.
    /// Don't keep the owner alive through this closure or the thread may never stop.
    pub on_result: F,
}

pub struct AktorThreadBody<E = Infallible, H = ()> {
    hand_over: PhantomData<fn(H)>,
    job: Job,
    failure: Arc<lock::Mutex<Option<(E, String)>>>,
}

#[derive(Clone)]
pub struct AktorThreadStop {
    state: Arc<Stop>,
}

struct Stop {
    blocking: bool,
    stopping: AtomicBool,
    sleeping: AtomicU32,
    changed: Arc<Event>,
}

pub(crate) struct Sleeper {
    index: u32,
    armed: AtomicBool,
}

#[must_use = "dropping the owner asks the thread to stop. In an EventLoop worker you can use `aktor_browser_thread_tied` instead"]
pub struct AktorThreadOwner {
    thread: Rc<ThreadControl>,
}

/// Dropping this wait doesn't cancel the close. Use `js_sys::Promise::from(closed)` to wait in JS.
pub struct AktorThreadClosed {
    promise: js_sys::Promise,
    wait: Option<JsFuture>,
}

struct ThreadControl {
    worker: Thread,
    job: u32,
    stop: AktorThreadStop,
}

#[derive(Er)]
pub enum AktorThreadError<E = Infallible> {
    Application(#[er(fmt_skip)] E),
    Failed,
}

#[derive(Er)]
pub(crate) enum BrowserThreadErr {
    Returned(crate::cross_core::OwnerError),
    Exited(JsData),
    Destroy(JsData),
}

pub(crate) struct Outcome<E> {
    pub never_entered: bool,
    pub failure: Option<(E, String)>,
    pub exited: ErResult<(), BrowserThreadErr>,
    pub destroyed: ErResult<(), BrowserThreadErr>,
}

pub(crate) struct Monitor<E> {
    thread: Rc<ThreadControl>,
    stop: Closure<dyn Fn() -> bool>,
    failure: Arc<lock::Mutex<Option<(E, String)>>>,
}

struct Job {
    run: Box<dyn FnOnce(js_sys::Array) -> LocalFuture<'static, Result<bool, JsValue>> + Send>,
    stop: AktorThreadStop,
}

struct Active {
    id: u32,
    abort: AbortHandle,
    stop: AktorThreadStop,
}

enum Start {
    Pending(Job),
    Cancelled,
}

static JOBS: lock::Mutex<RefCell<BTreeMap<u32, Start>>> =
    lock::Mutex::new(RefCell::new(BTreeMap::new()));
static NEXT: AtomicU32 = AtomicU32::new(1);
static TEMP_STACK: AtomicI32 = AtomicI32::new(0);

thread_local! {
    static ACTIVE: RefCell<Option<Active>> = const { RefCell::new(None) };
}

pub(crate) fn current_stop() -> Option<AktorThreadStop> {
    ACTIVE.with_borrow(|active| active.as_ref().map(|run| run.stop.clone()))
}

pub(crate) fn blocking() -> bool {
    ACTIVE.with_borrow(|active| active.as_ref().is_some_and(|run| run.stop.state.blocking))
}

pub(crate) fn supervise_group(
    kill: crate::AktorKillSwitch,
    closing: impl Future<Output = ()> + 'static,
) {
    let stop = Closure::<dyn Fn()>::new(move || kill.stop_with(crate::StopCause::Requested));
    runtime::register_group(&stop);

    spawn_local(async move {
        let mut closing = pin!(closing);

        poll_fn(|cx| {
            runtime::enter_group(&stop);
            let closed = closing.as_mut().poll(cx);

            if closed.is_pending() {
                runtime::leave_group(&stop);
            }
            closed
        })
        .await;

        runtime::group_closed();
    });
}

fn install_panic_hook() {
    // All workers share Rust's hook. The panic belongs to the worker that called it.
    static HOOK: Once = Once::new();
    HOOK.call_once(|| {
        let previous = panic::take_hook();
        panic::set_hook(Box::new(move |panic| {
            runtime::record_panic(&panic.to_string());
            previous(panic);
        }));
    });
}

#[derive(Er)]
struct OpenErr {
    exception: JsData,
}

fn browser_program() -> String {
    runtime::MODULE_URL.with(|url| runtime::program(url))
}

#[derive(Er)]
pub struct AktorBrowserThreadError {
    pub name: String,
    pub program: String,
}

#[track_caller]
pub fn aktor_browser_thread<E, H, F>(
    setup: AktorBrowserThread<E, H, F>,
) -> Result<AktorThreadOwner, (AktorBrowserThreadError, String)>
where
    E: Send + 'static,
    H: AktorHandOver,
    F: FnOnce(Result<(), (AktorThreadError<E>, String)>) + 'static,
{
    let monitor = launch(&setup.name, setup.hand_over, setup.body)?;
    let owner = monitor.owner();
    monitor.watch(setup.name, setup.on_result);
    Ok(owner)
}

/// Start a thread without an owner inside an aktor `EventLoop` worker.
/// When the worker's body ends it asks the thread to stop and waits for it.
/// Use [`aktor_browser_thread`] if you need to stop it earlier.
#[track_caller]
pub fn aktor_browser_thread_tied<E, H, F>(
    setup: AktorBrowserThread<E, H, F>,
) -> Result<(), (AktorBrowserThreadError, String)>
where
    E: Send + 'static,
    H: AktorHandOver,
    F: FnOnce(Result<(), (AktorThreadError<E>, String)>) + 'static,
{
    if ACTIVE.with_borrow(Option::is_none) {
        er_bail!(
            AktorBrowserThreadError::new(setup.name, browser_program()),
            "aktor_browser_thread_tied only works while an aktor EventLoop worker's body runs. Use aktor_browser_thread on the page."
        );
    }

    let monitor = launch(&setup.name, setup.hand_over, setup.body)?;
    monitor.watch(setup.name, setup.on_result);
    Ok(())
}

#[track_caller]
pub(crate) fn launch<E, H: AktorHandOver>(
    name: &str,
    hand_over: H,
    body: AktorThreadBody<E, H>,
) -> Result<Monitor<E>, (AktorBrowserThreadError, String)> {
    let program = browser_program();

    if blocking() {
        er_bail!(
            AktorBrowserThreadError::new(name, program),
            "Blocking can't receive a worker's startup errors. Use EventLoop to start another thread."
        );
    }

    install_panic_hook();
    let hand_over = hand_over.into_array();
    let stop = body.job.stop.clone();
    let job = insert(body.job);
    let worker = match runtime::open(
        name,
        &program,
        wasm_bindgen::module(),
        wasm_bindgen::memory(),
        TEMP_STACK.as_ptr() as u32,
        job,
        hand_over,
    ) {
        Ok(worker) => worker,
        Err(error) => {
            remove(job);
            er_bail!(
                AktorBrowserThreadError::new(name, program),
                OpenErr::new(error)
            );
        }
    };

    let thread = Rc::new(ThreadControl { worker, job, stop });
    let stopping = thread.clone();
    let stop = Closure::<dyn Fn() -> bool>::new(move || stopping.stop());
    runtime::supervise(&thread.worker, &stop);

    Ok(Monitor {
        thread,
        stop,
        failure: body.failure,
    })
}

fn insert(job: Job) -> u32 {
    JOBS.lock(|jobs| {
        let mut jobs = jobs.borrow_mut();
        let id = loop {
            let id = NEXT.fetch_add(1, Ordering::Relaxed);

            if !jobs.contains_key(&id) {
                break id;
            }
        };

        jobs.insert(id, Start::Pending(job));
        id
    })
}

fn cancel(id: u32) -> bool {
    let start = JOBS.lock(|jobs| {
        jobs.borrow_mut()
            .get_mut(&id)
            .map(|start| core::mem::replace(start, Start::Cancelled))
    });

    start.is_some()
}

fn remove(id: u32) -> bool {
    let job = JOBS.lock(|jobs| jobs.borrow_mut().remove(&id));
    let removed = job.is_some();

    drop(job);
    removed
}

#[wasm_bindgen]
#[doc(hidden)]
pub async fn __aktor_thread_start(id: u32, handed: js_sys::Array) -> Result<bool, JsValue> {
    let start = JOBS.lock(|jobs| {
        let mut jobs = jobs.borrow_mut();
        match jobs.get(&id)? {
            Start::Pending(_) => jobs.remove(&id),
            // The monitor still needs to know that the worker never entered the job.
            Start::Cancelled => Some(Start::Cancelled),
        }
    });

    let job = match start {
        Some(Start::Pending(job)) => job,
        Some(Start::Cancelled) => return Ok(false),
        None => return Err(JsValue::from_str("shared thread startup job is missing")),
    };
    let (abort, registration) = AbortHandle::new_pair();

    ACTIVE.set(Some(Active {
        id,
        abort,
        stop: job.stop,
    }));
    let result = Abortable::new((job.run)(handed), registration).await;
    ACTIVE.set(None);

    match result {
        Ok(result) => result,
        Err(_) => Err(JsValue::from_str(
            "browser thread cancelled before cleanup completed",
        )),
    }
}

#[wasm_bindgen]
#[doc(hidden)]
pub fn __aktor_thread_cancel(id: u32) {
    let abort = ACTIVE.with_borrow(|active| {
        active
            .as_ref()
            .filter(|run| run.id == id)
            .map(|run| run.abort.clone())
    });

    if let Some(abort) = abort {
        abort.abort();
    }
}
