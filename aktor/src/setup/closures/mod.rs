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
    note = "TokioTask and BevyTask intervals take the state lease: `|mut state: AktorTaskState<S>| async move {{ .. }}`",
    note = "every other kind borrows the state: `async |state: &mut S| {{ .. }}`"
)]
pub trait AktorIntervalShape<Kind: AktorMode, S: 'static, Shape> {
    fn boxed(self) -> Box<Kind::Interval<S>>;
}

/// A task interval, it gets the state lease.
pub struct Leased;
/// A thread interval, it borrows the state.
pub struct Borrowed;
/// A local interval, it borrows the state and never leaves its thread.
pub struct BorrowedHere;
/// Already boxed for its kind.
pub struct Boxed;

#[cfg(any(all(feature = "tokio", not(target_family = "wasm")), feature = "bevy"))]
impl<K, S: 'static, F, Fut> AktorIntervalShape<K, S, Leased> for F
where
    K: AktorMode<Interval<S> = dyn crate::task::hooks::AktorTaskInterval<S> + Send>,
    F: FnMut(crate::AktorTaskState<S>) -> Fut + Send + 'static,
    Fut: core::future::Future<Output = ()> + Send + 'static,
{
    fn boxed(self) -> Box<dyn crate::task::hooks::AktorTaskInterval<S> + Send> {
        Box::new(self)
    }
}

impl<K, S: 'static, F> AktorIntervalShape<K, S, Borrowed> for F
where
    K: AktorMode<Interval<S> = dyn AktorIntervalLogic<S> + Send>,
    F: for<'a> AsyncFnMut(&'a mut S) + Send + 'static,
{
    fn boxed(self) -> Box<dyn AktorIntervalLogic<S> + Send> {
        Box::new(self)
    }
}

impl<K, S: 'static, F> AktorIntervalShape<K, S, BorrowedHere> for F
where
    K: AktorMode<Interval<S> = dyn AktorIntervalLogic<S>>,
    F: for<'a> AsyncFnMut(&'a mut S) + 'static,
{
    fn boxed(self) -> Box<dyn AktorIntervalLogic<S>> {
        Box::new(self)
    }
}

// Not a shape anyone should reach for when their closure doesn't fit.
#[diagnostic::do_not_recommend]
impl<K: AktorMode, S: 'static> AktorIntervalShape<K, S, Boxed> for Box<K::Interval<S>> {
    fn boxed(self) -> Box<K::Interval<S>> {
        self
    }
}

/// An interval may borrow actor state across an await.
pub trait AktorIntervalLogic<S> {
    fn run<'a>(&'a mut self, state: &'a mut S) -> LocalFuture<'a, ()>;
}
impl<S, F> AktorIntervalLogic<S> for F
where
    F: for<'a> AsyncFnMut(&'a mut S),
{
    fn run<'a>(&'a mut self, state: &'a mut S) -> LocalFuture<'a, ()> {
        Box::pin(self(state))
    }
}

/// Converts an optional before or after hook to the callback its execution kind runs.
pub trait EachHook<T: ?Sized> {
    fn boxed(self) -> Option<Box<T>>;
}

impl<T: ?Sized> EachHook<T> for () {
    fn boxed(self) -> Option<Box<T>> {
        None
    }
}

impl<S, F> EachHook<dyn FnMut(&mut S, Operation) + Send> for F
where
    F: FnMut(&mut S, Operation) + Send + 'static,
{
    fn boxed(self) -> Option<Box<dyn FnMut(&mut S, Operation) + Send>> {
        Some(Box::new(self))
    }
}

impl<S, F> EachHook<dyn FnMut(&mut S, Operation)> for F
where
    F: FnMut(&mut S, Operation) + 'static,
{
    fn boxed(self) -> Option<Box<dyn FnMut(&mut S, Operation)>> {
        Some(Box::new(self))
    }
}

impl<S: 'static, F> From<F> for Box<dyn AktorIntervalLogic<S> + Send>
where
    F: for<'a> AsyncFnMut(&'a mut S) + Send + 'static,
{
    fn from(function: F) -> Self {
        Box::new(function)
    }
}
impl<S: 'static, F> From<F> for Box<dyn AktorIntervalLogic<S>>
where
    F: for<'a> AsyncFnMut(&'a mut S) + 'static,
{
    fn from(function: F) -> Self {
        Box::new(function)
    }
}
