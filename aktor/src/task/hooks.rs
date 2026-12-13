use super::{AktorTaskFuture, AktorTaskState};
use alloc::boxed::Box;
use core::future::Future;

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
