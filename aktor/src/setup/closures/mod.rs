mod impls;
#[cfg(any(aktor_threads, feature = "local"))]
mod steps;
pub mod thread;
#[cfg(any(aktor_threads, feature = "local"))]
pub use steps::{EndStep, StartStep, State, end_step, start_step};
pub use thread::*;

use super::AktorMode;
#[cfg(aktor_task)]
use crate::AktorCleanupFailure;
use crate::message::LocalFuture;
use alloc::boxed::Box;
use core::ops::AsyncFnMut;

#[cfg(aktor_task)]
pub type AktorEndFuture =
    core::pin::Pin<Box<dyn core::future::Future<Output = Result<(), AktorCleanupFailure>> + Send>>;

#[diagnostic::on_unimplemented(
    message = "invalid interval callback `{Self}` for a `{Kind}` actor",
    label = "the callback signature depends on the actor kind",
    note = "for TokioTask and BevyTask, accept a state lease and return a `Send` future, e.g. `move |mut state: AktorOnTaskState<S>| async move {{ .. }}`",
    note = "for all other kinds, borrow the state, e.g. `async |state: &mut S| {{ .. }}`"
)]
pub trait AktorIntervalShape<Kind: AktorMode, S: 'static, Shape> {
    fn boxed(self, token: super::seal::Token) -> Box<Kind::Interval<S>>;
}

#[cfg(aktor_task)]
#[derive(Debug)]
pub struct Leased;
#[derive(Debug)]
pub struct BorrowedWorker;
#[cfg(feature = "local")]
#[derive(Debug)]
pub struct BorrowedLocal;
#[cfg(aktor_threads)]
#[derive(Debug)]
pub struct BorrowedThread;

pub trait AktorIntervalLogic<S> {
    fn run<'a>(&'a mut self, state: &'a mut S) -> LocalFuture<'a, ()>;
}
