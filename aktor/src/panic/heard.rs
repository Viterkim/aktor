use super::{Payload, Placed};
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

const KEPT: usize = 64;

std::thread_local! {
    // Every poll reads COUNT. In one thread local with the list each read would check for its destructor first.
    static COUNT: Cell<u64> = const { Cell::new(0) };
    static HEARD: RefCell<List> = const { RefCell::new(List { panics: Vec::new(), forgot: 0 }) };
}

struct List {
    panics: Vec<Heard>,
    forgot: u64,
}

struct Heard {
    count: u64,
    whose: Whose,
    at: AktorPlace,
}

/// The hook only borrows the payload and the box is made after that, so the box's own address says nothing.
#[derive(PartialEq)]
enum Whose {
    /// The `String` moves into the box, so its text is still at the same address.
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
impl Whose {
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
    // Not a `Once`, a page isn't allowed to block while another thread adds the hook.
    static LISTENS: AtomicBool = AtomicBool::new(false);

    // Rust doesn't let a thread change the hook while it panics, so then the next call does it.
    if LISTENS.load(Ordering::Relaxed) || panicking() || LISTENS.swap(true, Ordering::Relaxed) {
        return;
    }
    add_hook();
}

#[cold]
fn add_hook() {
    let theirs = panic::take_hook();

    panic::set_hook(Box::new(move |info| {
        hears(info);
        theirs(info);
    }));
}

fn hears(info: &PanicHookInfo<'_>) {
    let at = info.location().map(AktorPlace::of);

    #[cfg(any(aktor_browser_threads, aktor_worker_server))]
    crate::js::hears(crate::report::Panicked {
        text: super::said(info.payload(), at.as_ref()),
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
    let heard = Heard {
        count,
        whose: Whose::of(payload),
        at,
    };

    // The list is already gone on a thread that's on its way out.
    let _ = HEARD.try_with(|list| {
        let mut list = list.borrow_mut();
        if list.panics.len() == KEPT {
            list.forgot = list.panics.remove(0).count + 1;
        }
        list.panics.push(heard);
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
        drop(since_then(since));
    }
}

#[cold]
fn since_then(since: u64) -> Option<(Vec<Heard>, bool)> {
    let take = |list: &RefCell<List>| {
        let mut list = list.borrow_mut();
        let first = list.panics.partition_point(|heard| heard.count < since);

        (list.panics.split_off(first), list.forgot > since)
    };
    HEARD.try_with(take).ok()
}

#[cold]
pub fn placed(payload: Payload, since: u64) -> Payload {
    #[cfg(aktor_browser_threads)]
    let payload = match payload.downcast::<crate::report::Panicked>() {
        Ok(thrown) => return Box::new(thrown_since(*thrown, since)),
        Err(payload) => payload,
    };

    let whose = Whose::of(&*payload);
    let Some((mut heard, forgot)) = since_then(since) else {
        return payload;
    };
    heard.retain(|heard| heard.whose == whose);

    let at = heard.pop().map(|heard| heard.at);
    let sure = match whose {
        // Two live `String`s can't share an address, so an older match is gone by now.
        Whose::Text { .. } => true,
        // The same literal can be thrown twice. One panic can still unwind while the other got caught in a destructor,
        // so all of them have to be from the same place.
        Whose::Literal { .. } | Whose::Other(_) => {
            !forgot && heard.iter().all(|other| Some(&other.at) == at.as_ref())
        }
    };

    match at {
        Some(at) if sure => Box::new(Placed { payload, at }),
        Some(_) | None => payload,
    }
}

/// JS only knows the last panics of its thread, and `at` can be from one long before.
#[cfg(aktor_browser_threads)]
fn thrown_since(mut thrown: crate::report::Panicked, since: u64) -> crate::report::Panicked {
    let heard = since_then(since).map_or_else(Vec::new, |(heard, _)| heard);

    if let Some(at) = thrown
        .at
        .take_if(|at| heard.iter().all(|heard| heard.at != *at))
    {
        let placed = alloc::format!("panicked at {at}");
        thrown.text = thrown.text.replacen(&placed, "panicked", 1);
    }
    thrown
}

pub fn resume(payload: Payload) -> ! {
    let payload = match payload.downcast::<Placed>() {
        Ok(placed) => {
            let Placed { payload, at } = *placed;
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
