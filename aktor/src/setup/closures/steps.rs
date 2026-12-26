use super::AktorEndCall;
use crate::{
    AktorCleanupFailure,
    message::{LocalFuture, consumed},
};
use alloc::{boxed::Box, string::String};
use core::{any::Any, ops::AsyncFnOnce};

pub type State = Box<dyn Any>;
pub type StartStep<E> = LocalFuture<'static, Result<State, (E, String)>>;
pub type EndStep = LocalFuture<'static, Result<(), AktorCleanupFailure>>;

pub fn start_step<S: 'static, Failed: 'static, E: 'static>(
    start: impl AsyncFnOnce() -> Result<S, (Failed, String)> + 'static,
    failed: fn(Failed) -> E,
) -> StartStep<E> {
    Box::pin(async move {
        match start().await {
            Ok(state) => Ok(Box::new(state) as State),
            Err((error, report)) => Err((failed(error), report)),
        }
    })
}

pub fn end_step<S: 'static, Mode: 'static>(
    end: impl AktorEndCall<S, Mode, Err: 'static> + 'static,
    state: State,
) -> EndStep {
    let state = state.downcast::<S>().unwrap_or_else(|_| consumed());
    Box::pin(end.run(*state))
}
