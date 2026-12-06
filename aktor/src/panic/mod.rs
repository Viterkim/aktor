// `push`, `catch` and `resume` only have callers in native owners, other builds still make a
// `Failure` in place, see `keep_during`.
#[cfg(any(aktor_dedicated, feature = "bevy"))]
mod impls;

use crate::report::PanicErr;
use alloc::{boxed::Box, vec::Vec};
use er::*;
use std::panic::{self, AssertUnwindSafe};

type Payload = Box<dyn core::any::Any + Send>;

/// The original unwind and any panics caught while closing the call or dropping other work.
pub struct Failure {
    pub payload: Payload,
    pub later: Vec<Payload>,
}

// The catch site isn't where the actor panicked.
pub fn panic_tree(payload: &Payload) -> ErTree<PanicErr> {
    let (panic, later) = first_panic(payload);

    ErTree {
        top: PanicErr(panic),
        src_location: None,
        sub: Vec::new(),
    }
    .er_add(later)
}

/// The panic that started the unwind, and the ones caught while cleaning up after it.
pub fn first_panic(payload: &Payload) -> (ErPanic, Vec<ErTree<PanicErr>>) {
    match payload.downcast_ref::<Failure>() {
        Some(failure) => {
            let (panic, mut later) = first_panic(&failure.payload);
            later.extend(failure.later.iter().map(panic_tree));
            (panic, later)
        }
        None => (ErPanic::from(&**payload), Vec::new()),
    }
}

#[cfg(feature = "std")]
pub(crate) fn keep_during<T, R>(value: T, action: impl FnOnce() -> R) -> (T, R) {
    match panic::catch_unwind(AssertUnwindSafe(action)) {
        Ok(result) => (value, result),
        Err(payload) => {
            if let Err(secondary) = panic::catch_unwind(AssertUnwindSafe(|| drop(value))) {
                panic::resume_unwind(Box::new(Failure {
                    payload,
                    later: alloc::vec![secondary],
                }));
            }
            panic::resume_unwind(payload);
        }
    }
}

#[cfg(aktor_shared_group)]
pub(crate) fn each(payload: Payload, mut caught: impl FnMut(Payload, bool)) {
    fn visit(payload: Payload, secondary: bool, caught: &mut impl FnMut(Payload, bool)) {
        match payload.downcast::<Failure>() {
            Ok(failure) => {
                visit(failure.payload, secondary, caught);
                for payload in failure.later {
                    visit(payload, true, caught);
                }
            }
            Err(payload) => caught(payload, secondary),
        }
    }
    visit(payload, false, &mut caught);
}

pub fn dispose_secondary(payload: Payload) {
    dispose_with(payload, |_| {});
}

/// Drops a caught panic without letting its destructor take the process down. A `Failure` drops
/// one payload at a time, two destructors panicking in one drop would abort.
pub fn dispose_with(payload: Payload, mut report: impl FnMut(&Payload)) {
    fn dispose(payload: Payload, report: &mut dyn FnMut(&Payload)) {
        match payload.downcast::<Failure>() {
            Ok(failure) => {
                let Failure { payload, later } = *failure;

                dispose(payload, report);
                for payload in later {
                    dispose(payload, report);
                }
            }
            Err(payload) => {
                if let Err(payload) = panic::catch_unwind(AssertUnwindSafe(|| drop(payload))) {
                    report(&payload);
                    core::mem::forget(payload);
                }
            }
        }
    }

    dispose(payload, &mut report);
}

pub fn drop_error<T>(value: T) -> Option<ErTree<PanicErr>> {
    let Err(payload) = panic::catch_unwind(AssertUnwindSafe(|| drop(value))) else {
        return None;
    };

    let mut tree = panic_tree(&payload);
    let mut later = Vec::new();
    dispose_with(payload, |secondary| later.push(panic_tree(secondary)));

    for panic in later {
        tree = tree.er_add(panic);
    }
    Some(tree)
}
