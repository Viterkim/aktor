mod impls;
pub mod thread;
pub use thread::*;

use super::AktorMode;
#[cfg(any(aktor_dedicated, feature = "bevy"))]
use crate::AktorCleanupFailure;
use crate::{message::LocalFuture, operation::AktorOperation};
use alloc::boxed::Box;
use core::ops::AsyncFnMut;

#[cfg(any(aktor_dedicated, feature = "bevy"))]
pub type AktorEndFuture =
    core::pin::Pin<Box<dyn core::future::Future<Output = Result<(), AktorCleanupFailure>> + Send>>;

#[diagnostic::on_unimplemented(
    message = "`{Self}` isn't an interval a `{Kind}` actor runs",
    label = "expected the interval shape this kind takes",
    note = "TokioTask and BevyTask intervals take the state lease and return a `Send` future: `move |mut state: AktorTaskState<S>| async move {{ .. }}`",
    note = "every other kind borrows the state: `async |state: &mut S| {{ .. }}`"
)]
pub trait AktorIntervalShape<Kind: AktorMode, S: 'static, Shape> {
    fn boxed(self, token: super::seal::Token) -> Box<Kind::Interval<S>>;
}

pub struct Leased;
pub struct Borrowed;
pub struct BorrowedHere;

pub trait AktorIntervalLogic<S> {
    fn run<'a>(&'a mut self, state: &'a mut S) -> LocalFuture<'a, ()>;
}

pub trait EachHook<T: ?Sized> {
    fn boxed(self) -> Option<Box<T>>;
}
