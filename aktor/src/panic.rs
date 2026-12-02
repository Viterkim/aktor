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
    if let Some(failure) = payload.downcast_ref::<Failure>() {
        return panic_tree(&failure.payload).er_add(failure.later.iter().map(panic_tree));
    }

    ErTree {
        top: PanicErr(ErPanic::from(&**payload)),
        src_location: None,
        sub: Vec::new(),
    }
}

#[cfg(any(aktor_dedicated, feature = "bevy"))]
impl Failure {
    pub(crate) fn push(&mut self, payload: Payload) {
        self.later.push(payload);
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

pub fn dispose_secondary(payload: Box<dyn std::any::Any + Send>) {
    dispose_with(payload, |_| {});
}

pub fn dispose_with(
    payload: Box<dyn std::any::Any + Send>,
    report: impl FnOnce(&Box<dyn std::any::Any + Send>),
) {
    if let Err(payload) = panic::catch_unwind(AssertUnwindSafe(|| drop(payload))) {
        report(&payload);
        std::mem::forget(payload);
    }
}

pub fn drop_error<T>(value: T) -> Option<ErTree<PanicErr>> {
    let Err(payload) = panic::catch_unwind(AssertUnwindSafe(|| drop(value))) else {
        return None;
    };

    let mut tree = panic_tree(&payload);
    let mut later = None;
    dispose_with(payload, |secondary| {
        later = Some(panic_tree(secondary));
    });
    if let Some(later) = later {
        tree = tree.er_add(later);
    }
    Some(tree)
}
