use super::{AktorTaskFuture, AktorTaskState};
use alloc::boxed::Box;
use core::future::Future;

/// An interval run with an exclusive lease on the task state.
pub trait AktorTaskInterval<S> {
    fn run(&mut self, state: AktorTaskState<S>) -> AktorTaskFuture<'static, ()>;
}
impl<S, F, Fut> AktorTaskInterval<S> for F
where
    S: 'static,
    F: FnMut(AktorTaskState<S>) -> Fut,
    Fut: Future<Output = ()> + Send + 'static,
{
    fn run(&mut self, state: AktorTaskState<S>) -> AktorTaskFuture<'static, ()> {
        Box::pin(self(state))
    }
}

impl<S, F, Fut> From<F> for Box<dyn AktorTaskInterval<S> + Send>
where
    S: 'static,
    F: FnMut(AktorTaskState<S>) -> Fut + Send + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    fn from(function: F) -> Self {
        Box::new(function)
    }
}
