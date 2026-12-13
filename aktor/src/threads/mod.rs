pub(crate) mod lock;

mod runtime;

pub(crate) use runtime::Thread;

use crate::{cross_core::OwnerError, message::LocalFuture};
use alloc::{boxed::Box, collections::BTreeMap};
use core::{
    cell::RefCell,
    sync::atomic::{AtomicU32, Ordering},
};
use er::*;
use futures_util::future::{AbortHandle, Abortable};
use wasm_bindgen::prelude::*;

type Job = Box<dyn FnOnce() -> LocalFuture<'static, ErResult<(), OwnerError>> + Send>;

enum Start {
    Pending(Job),
    Cancelled,
}

static JOBS: lock::Mutex<RefCell<BTreeMap<u32, Start>>> =
    lock::Mutex::new(RefCell::new(BTreeMap::new()));
static NEXT: AtomicU32 = AtomicU32::new(1);

thread_local! {
    static ACTIVE: RefCell<Option<(u32, AbortHandle)>> = const { RefCell::new(None) };
}

pub(crate) fn insert(job: Job) -> u32 {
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

pub(crate) fn cancel(id: u32) -> bool {
    let start = JOBS.lock(|jobs| {
        jobs.borrow_mut()
            .get_mut(&id)
            .map(|start| core::mem::replace(start, Start::Cancelled))
    });

    match start {
        Some(Start::Pending(job)) => {
            drop(job);
            true
        }
        Some(Start::Cancelled) | None => false,
    }
}

pub(crate) fn remove(id: u32) -> bool {
    let job = JOBS.lock(|jobs| jobs.borrow_mut().remove(&id));
    let removed = job.is_some();

    drop(job);
    removed
}

#[wasm_bindgen]
#[doc(hidden)]
pub async fn __aktor_thread_start(id: u32) -> Result<(), JsValue> {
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
        Some(Start::Cancelled) => return Ok(()),
        None => return Err(JsValue::from_str("shared actor startup job is missing")),
    };
    let (abort, registration) = AbortHandle::new_pair();

    ACTIVE.with(|active| *active.borrow_mut() = Some((id, abort)));
    let result = Abortable::new(async move { job().await }, registration).await;
    let active = ACTIVE.with(|active| core::mem::take(&mut *active.borrow_mut()));
    drop(active);

    match result {
        Ok(Ok(())) => Ok(()),
        Ok(Err(error)) => Err(JsValue::from_str(&error.er_report())),
        Err(_) => Err(JsValue::from_str(
            "shared actor cancelled before cleanup completed",
        )),
    }
}

#[wasm_bindgen]
#[doc(hidden)]
pub fn __aktor_thread_cancel(id: u32) {
    let abort = ACTIVE.with(|active| {
        active
            .borrow()
            .as_ref()
            .filter(|(job, _)| *job == id)
            .map(|(_, abort)| abort.clone())
    });

    if let Some(abort) = abort {
        abort.abort();
    }
}
