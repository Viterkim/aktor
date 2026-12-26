use super::{AktorStartReason, LaunchError, StartAnswer, StartFailure};
use crate::{
    AktorGroupError, FailureId,
    local::{Completion, Observed, OwnerError},
    waker::{Payload, Theirs},
};
use alloc::{boxed::Box, rc::Rc, string::String};
use core::{
    any::Any,
    cell::{Cell, RefCell},
    future::Future,
    pin::Pin,
    task::{Context, Poll},
};
use er::*;

struct Shared<T> {
    value: RefCell<Option<T>>,
    alive: Cell<bool>,
    wake: RefCell<Theirs>,
    caught: Box<dyn Fn(Payload)>,
}
impl<T> Shared<T> {
    fn finish(&self) {
        self.alive.set(false);

        let wake = self.wake.take();
        wake.wake(&self.caught);
    }
}

pub struct Sender<T> {
    shared: Rc<Shared<T>>,
}

pub(crate) fn started(
    result: Result<(), (Box<dyn Any>, String)>,
    aborted: impl FnOnce() -> bool,
    fail: impl FnOnce(ErSnapshot) -> FailureId,
    publish: impl FnOnce(StartAnswer),
) -> Result<(), Observed> {
    let error = match result {
        Ok(()) if aborted() => {
            publish(Err(AktorGroupError::Stopping.er(AktorStartReason::Stopping)));
            return Ok(());
        }
        Ok(()) => {
            publish(Ok(()));
            return Ok(());
        }
        Err(error) => error,
    };

    let mut failure = LaunchError::init(error);
    let id = fail(failure.er_snapshot());
    failure.top.failure_id = Some(id);
    let report = failure.er_snapshot();
    publish(Err(failure));

    let error = OwnerError::SetupDiagnostic { id };
    Err((
        error,
        error.er_save("what your `start` returned", report).into(),
    ))
}

pub(crate) async fn lost(owner: &Completion) -> StartFailure<Box<dyn Any>> {
    let Err((error, report)) = owner.observe().await else {
        return er_new!(LaunchError {
            reason: AktorStartReason::Stopping,
            failure_id: None,
            init: None,
        });
    };

    let reason = match error {
        OwnerError::Cancelled => AktorStartReason::Stopping,
        #[cfg(feature = "std")]
        OwnerError::SetupPanic => AktorStartReason::Init,
        OwnerError::SetupDiagnostic { .. }
        | OwnerError::Cleanup
        | OwnerError::CleanupFailure { .. }
        | OwnerError::Runner => AktorStartReason::Init,
    };

    error.er_save("the actor's report", report).er(reason)
}

pub struct Receiver<T> {
    shared: Rc<Shared<T>>,
}

pub fn channel<T>(caught: impl Fn(Payload) + 'static) -> (Sender<T>, Receiver<T>) {
    let shared = Rc::new(Shared {
        value: RefCell::new(None),
        alive: Cell::new(true),
        wake: RefCell::default(),
        caught: Box::new(caught),
    });

    (
        Sender {
            shared: shared.clone(),
        },
        Receiver { shared },
    )
}
impl<T> Sender<T> {
    pub fn send(self, value: T) {
        *self.shared.value.borrow_mut() = Some(value);
    }
}
impl<T> Drop for Sender<T> {
    fn drop(&mut self) {
        self.shared.finish();
    }
}
impl<T> Future for Receiver<T> {
    type Output = Option<T>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let previous = self.shared.wake.replace(Theirs::of(cx));
        drop(previous);

        if self.shared.alive.get() {
            return Poll::Pending;
        }

        drop(self.shared.wake.take());
        Poll::Ready(self.shared.value.take())
    }
}

impl<T> Drop for Receiver<T> {
    fn drop(&mut self) {
        drop(self.shared.wake.take());
    }
}
