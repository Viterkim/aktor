use super::{LocatedPanic, Payload};
use crate::AktorPlace;
use alloc::{boxed::Box, string::String, vec::Vec};
use core::{
    any::{Any, TypeId},
    cell::{Cell, RefCell},
};
use std::{
    panic::{self, PanicHookInfo},
    sync::atomic::{AtomicBool, Ordering},
    thread::panicking,
};

const CAPACITY: usize = 64;

std::thread_local! {
    // Every poll reads COUNT. Keep it out of the thread local with a destructor.
    static COUNT: Cell<u64> = const { Cell::new(0) };
    static LOCATIONS: RefCell<Locations> = const { RefCell::new(Locations { panics: Vec::new(), evicted_before: 0 }) };
}

struct Locations {
    panics: Vec<PanicLocation>,
    evicted_before: u64,
}

struct PanicLocation {
    count: u64,
    key: PayloadKey,
    at: AktorPlace,
}

// The panic hook runs before boxing, so the box's address can't identify the payload.
#[derive(PartialEq)]
enum PayloadKey {
    Text {
        address: usize,
        capacity: usize,
        text: String,
    },
    Literal {
        address: usize,
        text: &'static str,
    },
    Other(TypeId),
}
impl PayloadKey {
    fn of(payload: &(dyn Any + Send)) -> Self {
        if let Some(text) = payload.downcast_ref::<String>() {
            return Self::Text {
                address: text.as_ptr().addr(),
                capacity: text.capacity(),
                text: text.clone(),
            };
        }

        match payload.downcast_ref::<&'static str>() {
            Some(text) => Self::Literal {
                address: text.as_ptr().addr(),
                text,
            },
            None => Self::Other(payload.type_id()),
        }
    }
}

#[inline]
pub fn listen() {
    // A `Once` could block the browser's main thread.
    static INSTALLED: AtomicBool = AtomicBool::new(false);

    // Setting the hook during a panic aborts the process.
    if INSTALLED.load(Ordering::Relaxed) || panicking() || INSTALLED.swap(true, Ordering::Relaxed) {
        return;
    }
    add_hook();
}

#[cold]
fn add_hook() {
    let previous = panic::take_hook();

    panic::set_hook(Box::new(move |info| {
        record_panic(info);
        previous(info);
    }));
}

fn record_panic(info: &PanicHookInfo<'_>) {
    let at = info.location().map(AktorPlace::of);

    #[cfg(any(aktor_browser_threads, aktor_worker_server))]
    crate::js::report_panic(crate::report::Panicked {
        text: super::panic_text(info.payload(), at.as_ref()),
        at: at.clone(),
    });

    if cfg!(panic = "unwind")
        && let Some(at) = at
    {
        remember(info.payload(), at);
    }
}

fn remember(payload: &(dyn Any + Send), at: AktorPlace) {
    let count = COUNT.get();
    COUNT.set(count + 1);
    let location = PanicLocation {
        count,
        key: PayloadKey::of(payload),
        at,
    };

    let _ = LOCATIONS.try_with(|list| {
        let mut list = list.borrow_mut();
        if list.panics.len() == CAPACITY {
            list.evicted_before = list.panics.remove(0).count + 1;
        }
        list.panics.push(location);
    });
}

#[inline]
pub fn start() -> u64 {
    listen();
    COUNT.get()
}

#[inline]
pub fn forget(since: u64) {
    if COUNT.get() != since {
        drop(take_since(since));
    }
}

#[cold]
fn take_since(since: u64) -> Option<(Vec<PanicLocation>, bool)> {
    let take = |list: &RefCell<Locations>| {
        let mut list = list.borrow_mut();
        let first = list
            .panics
            .partition_point(|location| location.count < since);

        (list.panics.split_off(first), list.evicted_before > since)
    };
    LOCATIONS.try_with(take).ok()
}

#[cold]
pub fn with_location(payload: Payload, since: u64) -> Payload {
    #[cfg(aktor_browser_threads)]
    let payload = match payload.downcast::<crate::report::Panicked>() {
        Ok(thrown) => return Box::new(thrown_since(*thrown, since)),
        Err(payload) => payload,
    };

    let key = PayloadKey::of(&*payload);
    let Some((mut locations, truncated)) = take_since(since) else {
        return payload;
    };
    locations.retain(|location| location.key == key);

    let at = locations.pop().map(|location| location.at);
    let unambiguous = match key {
        PayloadKey::Text { .. } => true,
        PayloadKey::Literal { .. } | PayloadKey::Other(_) => {
            !truncated && locations.iter().all(|other| Some(&other.at) == at.as_ref())
        }
    };

    match at {
        Some(at) if unambiguous => Box::new(LocatedPanic { payload, at }),
        Some(_) | None => payload,
    }
}

#[cfg(aktor_browser_threads)]
fn thrown_since(mut thrown: crate::report::Panicked, since: u64) -> crate::report::Panicked {
    let locations = take_since(since).map_or_else(Vec::new, |(locations, _)| locations);

    if let Some(at) = thrown
        .at
        .take_if(|at| locations.iter().all(|location| location.at != *at))
    {
        let prefix = alloc::format!("panicked at {at}");
        thrown.text = thrown.text.replacen(&prefix, "panicked", 1);
    }
    thrown
}

pub fn resume(payload: Payload) -> ! {
    let payload = match payload.downcast::<LocatedPanic>() {
        Ok(located) => {
            let LocatedPanic { payload, at } = *located;
            remember(&*payload, at);
            payload
        }
        Err(payload) => payload,
    };
    #[cfg(aktor_browser_threads)]
    let payload = match payload.downcast::<crate::report::Panicked>() {
        Ok(thrown) => Box::new(thrown.text),
        Err(payload) => payload,
    };

    panic::resume_unwind(payload)
}
