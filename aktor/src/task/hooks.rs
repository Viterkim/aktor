use super::{AktorOnTaskState, AktorTaskFuture, IntervalRun, Message, launch::interval_message};
use crate::{lock::Mutex, serve::Due};
use alloc::{boxed::Box, sync::Arc};
use core::future::Future;

pub trait AktorTaskInterval<S> {
    fn run(&mut self, state: AktorOnTaskState<S>) -> AktorTaskFuture<'static, ()>;
    fn messages(self: Box<Self>) -> Box<dyn FnMut(Due) -> Message + Send>;
}
impl<S, F, Fut> AktorTaskInterval<S> for F
where
    S: Send + 'static,
    F: FnMut(AktorOnTaskState<S>) -> Fut + Send + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    fn run(&mut self, state: AktorOnTaskState<S>) -> AktorTaskFuture<'static, ()> {
        Box::pin(self(state))
    }

    fn messages(self: Box<Self>) -> Box<dyn FnMut(Due) -> Message + Send> {
        let run: IntervalRun<S> = Arc::new(Mutex::new(Some(self)));

        Box::new(move |due| interval_message(run.clone(), due))
    }
}
