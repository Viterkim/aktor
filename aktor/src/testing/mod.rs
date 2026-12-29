mod impls;
#[cfg(aktor_threads)]
mod native;
#[cfg(aktor_threads)]
pub use native::{Mock, drive};

use crate::{
    dispatch::{Described, Export},
    message::LocalFuture,
    message::body::Runs,
};
use alloc::{boxed::Box, vec::Vec};
use core::{
    any::{Any, TypeId},
    marker::PhantomData,
    ops::AsyncFnMut,
};
use er::*;

/// Give functions test responses. Each actor has its own handlers.
pub struct Preset<S, Role = ()> {
    handlers: Handlers,
    state: PhantomData<fn() -> (S, Role)>,
}

pub struct Handler<S, Role> {
    entry: Entry,
    state: PhantomData<fn() -> (S, Role)>,
}

struct Callback<F, I, O> {
    function: F,
    types: PhantomData<fn(I) -> O>,
}

type Value = Box<dyn Any>;

#[doc(hidden)]
#[derive(Default)]
pub struct Handlers {
    entries: Vec<Entry>,
}

struct Entry {
    name: &'static str,
    body: TypeId,
    handler: Box<dyn Run + Send>,
}

#[doc(hidden)]
#[derive(Er)]
pub enum HandlerErr {
    Missing {
        operation: &'static str,
        handlers: Vec<&'static str>,
    },
    WrongInput {
        operation: &'static str,
        expected: &'static str,
    },
}

trait Run {
    fn run(
        &mut self,
        name: &'static str,
        input: Value,
    ) -> LocalFuture<'_, ErResult<Value, HandlerErr>>;
}

#[doc(hidden)]
pub fn handler<D, F>(function: F) -> Handler<D::State, D::Role>
where
    D: Described<Export: Export<Function = D>> + 'static,
    F: AsyncFnMut(D::Input) -> D::Output + Send + 'static,
{
    Handler {
        entry: Entry {
            name: <D::Export as Export>::NAME,
            body: TypeId::of::<Runs<D::Export>>(),
            handler: Box::new(Callback::<F, D::Input, D::Output> {
                function,
                types: PhantomData,
            }),
        },
        state: PhantomData,
    }
}
