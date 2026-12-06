mod impls;
pub mod thread;
pub use thread::*;

use super::AktorMode;
use crate::{AktorCleanupFailure, message::LocalFuture, operation::Operation};
use alloc::boxed::Box;
use core::ops::AsyncFnMut;

pub type AktorEndFuture =
    core::pin::Pin<Box<dyn core::future::Future<Output = Result<(), AktorCleanupFailure>> + Send>>;

/// Turns an interval closure into what its kind runs. The marker tells the shapes apart, a
/// caller never names it.
#[diagnostic::on_unimplemented(
    message = "`{Self}` isn't an interval a `{Kind}` actor runs",
    label = "expected the interval shape this kind takes",
    note = "TokioTask and BevyTask intervals take the state lease and return a `Send` future: `move |mut state: AktorTaskState<S>| async move {{ .. }}`",
    note = "every other kind borrows the state: `async |state: &mut S| {{ .. }}`"
)]
pub trait AktorIntervalShape<Kind: AktorMode, S: 'static, Shape> {
    fn boxed(self, token: super::seal::Token) -> Box<Kind::Interval<S>>;
}

/// A task interval, it gets the state lease.
pub struct Leased;
/// A thread interval, it borrows the state.
pub struct Borrowed;
/// A local interval, it borrows the state and never leaves its thread.
pub struct BorrowedHere;

/// An interval may borrow actor state across an await.
pub trait AktorIntervalLogic<S> {
    fn run<'a>(&'a mut self, state: &'a mut S) -> LocalFuture<'a, ()>;
}

/// Converts an optional before or after hook to the callback its execution kind runs.
pub trait EachHook<T: ?Sized> {
    fn boxed(self) -> Option<Box<T>>;
}
