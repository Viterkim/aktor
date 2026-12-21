#[cfg(any(aktor_dedicated, feature = "bevy"))]
mod impls;

#[cfg(feature = "local")]
use crate::local::panic::Reported;
use alloc::{boxed::Box, string::String, vec::Vec};
use core::{
    future::{Future, poll_fn},
    pin::Pin,
    task::{Context, Poll},
};
use er::*;
use std::panic::{self, AssertUnwindSafe};

type Payload = Box<dyn core::any::Any + Send>;

pub struct Failure {
    pub payload: Payload,
    pub later: Vec<Payload>,
}

pub fn panic_texts(payload: &Payload) -> Vec<String> {
    match payload.downcast_ref::<Failure>() {
        Some(failure) => {
            let mut texts = panic_texts(&failure.payload);
            texts.extend(failure.later.iter().flat_map(panic_texts));
            texts
        }
        None => alloc::vec![payload.er_panic_text()],
    }
}

pub(crate) fn keep_during<T, R>(value: T, action: impl FnOnce() -> R) -> (T, R) {
    keep_result(value, panic::catch_unwind(AssertUnwindSafe(action)))
}

fn keep_result<T, R>(value: T, result: std::thread::Result<R>) -> (T, R) {
    match result {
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

pub fn poll_caught<F: Future>(
    future: Pin<&mut F>,
    cx: &mut Context<'_>,
) -> Poll<std::thread::Result<F::Output>> {
    match panic::catch_unwind(AssertUnwindSafe(|| future.poll(cx))) {
        Ok(poll) => poll.map(Ok),
        Err(payload) => Poll::Ready(Err(payload)),
    }
}

pub async fn run_cleanup<F: Future>(future: F) -> F::Output {
    let mut future = Box::pin(future);
    let result = poll_fn(|cx| poll_caught(future.as_mut(), cx)).await;

    let (future, output) = keep_result(future, result);
    keep_during(output, || drop(future)).0
}

#[cfg(aktor_shared_group)]
pub(crate) fn each(payload: Payload, mut caught: impl FnMut(Payload, bool)) {
    fn visit(payload: Payload, secondary: bool, caught: &mut dyn FnMut(Payload, bool)) {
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

// Drop one payload at a time so two panicking destructors in a Failure can't abort.
pub fn dispose_with(payload: Payload, mut report: impl FnMut(&Payload)) {
    fn dispose(payload: Payload, report: &mut dyn FnMut(&Payload)) {
        #[cfg(feature = "local")]
        let payload = match payload.downcast::<Reported>() {
            Ok(reported) => return dispose(reported.0, report),
            Err(payload) => payload,
        };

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

pub fn drop_error<T>(value: T) -> Result<(), Vec<String>> {
    let Err(payload) = panic::catch_unwind(AssertUnwindSafe(|| drop(value))) else {
        return Ok(());
    };

    Err(panic_report(payload))
}

pub fn panic_report(payload: Payload) -> Vec<String> {
    let mut texts = panic_texts(&payload);
    dispose_with(payload, |secondary| texts.extend(panic_texts(secondary)));
    texts
}
