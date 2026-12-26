mod impls;

#[cfg(feature = "local")]
pub use impls::keep_during;
pub use impls::{boxed, boxed_closure};

use super::LocalFuture;
use crate::{
    dispatch::{Export, Input, Output, State},
    operation::AktorOperation,
};
use alloc::boxed::Box;
use core::{
    any::{Any, TypeId},
    future::Future,
    marker::PhantomData,
    ops::AsyncFnOnce,
    pin::Pin,
};

pub type Run<Call, O> = for<'a> fn(&'a mut dyn Any, Call, Around<'a, O>) -> LocalFuture<'a, ()>;

pub trait Body<S, I, O>: Send + 'static {
    type Kept: Send + 'static;

    fn kept(self) -> Self::Kept;

    fn id() -> TypeId {
        TypeId::of::<Self>()
    }

    fn run(
        state: &mut dyn Any,
        call: Packed<Self::Kept, I>,
        around: Around<'_, O>,
    ) -> impl Future<Output = ()>;
}

#[derive(Debug)]
pub struct Packed<K, I>(Option<(I, K)>);

#[derive(Debug)]
pub struct Runs<E>(pub PhantomData<fn() -> E>);

#[derive(Debug)]
pub struct Reads<E>(pub PhantomData<fn() -> E>);

pub type SendFuture<O> = Pin<Box<dyn Future<Output = O> + Send>>;

/// `Fut` is the same future `lend` makes anyway, but nobody can say in here that it's `Send`.
/// Only the call knows, so it sends the type along.
pub trait Lend<L, I, O> {
    fn lend<Fut>(lease: L, input: I) -> SendFuture<(L, O)>
    where
        L: 'static,
        Fut: Future<Output = (L, O)> + Send + 'static;
}

struct Proven<Fut>(Option<Pin<Box<Fut>>>);

pub trait Hooks {
    fn before(&mut self, state: &mut dyn Any, operation: AktorOperation);
    fn after(&mut self, state: &mut dyn Any, operation: AktorOperation);
}

pub trait Answers<O> {
    fn answer(&self, output: O);
}

pub struct Around<'a, O> {
    pub hooks: Option<&'a mut dyn Hooks>,
    pub operation: AktorOperation,
    pub answer: Option<&'a dyn Answers<O>>,
}
