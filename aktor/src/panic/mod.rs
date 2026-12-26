mod heard;
#[cfg(any(aktor_threads, feature = "bevy"))]
mod impls;
#[cfg(all(test, panic = "unwind"))]
mod tests;

#[cfg(any(aktor_browser_threads, aktor_worker_server))]
pub use heard::listen;
pub use heard::resume;

#[cfg(feature = "local")]
use crate::local::panic::Reported;
use crate::{AktorPlace, report::Panicked};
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

/// Only [`resume`] may throw this on, the user wants his own payload back.
pub struct Placed {
    payload: Payload,
    at: AktorPlace,
}

pub fn panics_in(payload: &Payload) -> Vec<Panicked> {
    if let Some(failure) = payload.downcast_ref::<Failure>() {
        let mut panics = panics_in(&failure.payload);
        panics.extend(failure.later.iter().flat_map(panics_in));
        return panics;
    }

    if let Some(panic) = payload.downcast_ref::<Panicked>() {
        return alloc::vec![panic.clone()];
    }

    let (payload, at) = match payload.downcast_ref::<Placed>() {
        Some(placed) => (&placed.payload, Some(&placed.at)),
        None => (payload, None),
    };
    alloc::vec![Panicked {
        text: said(&**payload, at),
        at: at.cloned(),
    }]
}

fn said(payload: &(dyn core::any::Any + Send), at: Option<&AktorPlace>) -> String {
    let said = payload.er_panic_text();

    match (at, said.strip_prefix("panicked")) {
        (Some(at), Some(rest)) => alloc::format!("panicked at {at}{rest}"),
        (Some(_) | None, _) => said,
    }
}

pub fn keep_during<T, R>(value: T, action: impl FnOnce() -> R) -> (T, R) {
    if !core::mem::needs_drop::<T>() {
        return (value, action());
    }

    keep_result(value, catch(action))
}

fn keep_result<T, R>(value: T, result: std::thread::Result<R>) -> (T, R) {
    match result {
        Ok(result) => (value, result),
        Err(payload) => {
            if let Err(secondary) = catch(|| drop(value)) {
                resume(Box::new(Failure {
                    payload,
                    later: alloc::vec![secondary],
                }));
            }
            resume(payload);
        }
    }
}

/// Use this and not `catch_unwind`, that one loses the place of the panic. On a browser thread it also misses
/// what JS throws, and a panic in a closure that JS called is a JS exception by then.
#[inline]
pub fn catch<R>(action: impl FnOnce() -> R) -> std::thread::Result<R> {
    if cfg!(panic = "abort") {
        return Ok(action());
    }

    let since = heard::start();
    match catch_unplaced(action) {
        Ok(output) => {
            heard::forget(since);
            Ok(output)
        }
        Err(payload) => Err(heard::placed(payload, since)),
    }
}

#[inline]
fn catch_unplaced<R>(action: impl FnOnce() -> R) -> std::thread::Result<R> {
    #[cfg(all(aktor_browser_threads, panic = "unwind"))]
    {
        let mut ended = None;
        let mut action = Some(action);
        // Every polled future gets its own copy of this function, so the JS part is behind a dyn.
        let thrown = crate::threads::catch_thrown(&mut || {
            if let Some(action) = action.take() {
                ended = Some(panic::catch_unwind(AssertUnwindSafe(action)));
            }
        });
        if let Some(thrown) = thrown {
            return Err(Box::new(thrown));
        }
        // JS doesn't tell us about a stack overflow, and that has to stay a trap.
        ended.unwrap_or_else(|| core::arch::wasm32::unreachable())
    }

    #[cfg(not(all(aktor_browser_threads, panic = "unwind")))]
    panic::catch_unwind(AssertUnwindSafe(action))
}

pub fn poll_caught<F: Future>(
    future: Pin<&mut F>,
    cx: &mut Context<'_>,
) -> Poll<std::thread::Result<F::Output>> {
    match catch(|| future.poll(cx)) {
        Ok(poll) => poll.map(Ok),
        Err(payload) => Poll::Ready(Err(payload)),
    }
}

#[cfg(aktor_shared_group)]
pin_project_lite::pin_project! {
    pub struct Caught<F> {
        #[pin]
        future: F,
    }
}
#[cfg(aktor_shared_group)]
impl<F> Caught<F> {
    pub fn new(future: F) -> Self {
        Self { future }
    }
}
#[cfg(aktor_shared_group)]
impl<F: Future> Future for Caught<F> {
    type Output = std::thread::Result<F::Output>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        poll_caught(self.project().future, cx)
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

#[cfg(any(aktor_threads, feature = "bevy", aktor_worker_server))]
pub fn dispose_secondary(payload: Payload) {
    dispose_with(payload, |_| {});
}

// Drop one payload at a time, so two panicking destructors in a Failure can't abort.
pub fn dispose_with(payload: Payload, mut report: impl FnMut(&Payload)) {
    fn dispose(payload: Payload, report: &mut dyn FnMut(&Payload)) {
        #[cfg(feature = "local")]
        let payload = match payload.downcast::<Reported>() {
            Ok(reported) => return dispose(reported.0, report),
            Err(payload) => payload,
        };
        let payload = match payload.downcast::<Placed>() {
            Ok(placed) => return dispose(placed.payload, report),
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
                if let Err(payload) = catch(|| drop(payload)) {
                    report(&payload);
                    core::mem::forget(payload);
                }
            }
        }
    }

    dispose(payload, &mut report);
}

pub fn drop_error<T>(value: T) -> Result<(), Vec<Panicked>> {
    caught(|| drop(value))
}

/// On the page this catches a trap too. A worker that traps is gone, and the page hears about it.
pub fn caught(action: impl FnOnce()) -> Result<(), Vec<Panicked>> {
    #[cfg(aktor_browser_threads)]
    if crate::threads::on_page() {
        let mut ended = Ok(());
        crate::threads::catch_trap(|| ended = caught_panic(action))?;
        return ended;
    }

    caught_panic(action)
}

fn caught_panic(action: impl FnOnce()) -> Result<(), Vec<Panicked>> {
    let Err(payload) = catch(action) else {
        return Ok(());
    };
    Err(panic_report(payload))
}

pub fn panic_report(payload: Payload) -> Vec<Panicked> {
    let mut panics = panics_in(&payload);
    dispose_with(payload, |secondary| panics.extend(panics_in(secondary)));
    panics
}

pub fn lines(panics: &[Panicked]) -> String {
    let lines: Vec<_> = panics.iter().map(|panic| panic.text.as_str()).collect();
    lines.join("\n")
}
