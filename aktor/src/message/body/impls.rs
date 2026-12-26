use super::*;
use crate::{dispatch::ReadExport, message::consumed};
use core::ops::{Deref, DerefMut};

#[cfg(all(feature = "std", any(aktor_shared_group, feature = "local")))]
pub use crate::panic::keep_during;
#[cfg(not(all(feature = "std", any(aktor_shared_group, feature = "local"))))]
pub fn keep_during<T, R>(value: T, action: impl FnOnce() -> R) -> (T, R) {
    (value, action())
}

macro_rules! function {
    ($runs:ident, $export:ident, $access:ident) => {
        impl<E> Default for $runs<E> {
            fn default() -> Self {
                Self(PhantomData)
            }
        }
        impl<E> Clone for $runs<E> {
            fn clone(&self) -> Self {
                Self(PhantomData)
            }
        }
        impl<E: $export, L> Lend<L, Input<E::Function>, Output<E::Function>> for $runs<E>
        where
            E: 'static,
            L: $access<Target = State<E::Function>>,
        {
            #[inline(always)]
            fn lend<Fut>(
                lease: L,
                input: Input<E::Function>,
            ) -> SendFuture<(L, Output<E::Function>)>
            where
                L: 'static,
                Fut: Future<Output = (L, Output<E::Function>)> + Send + 'static,
            {
                proven::<_, Fut>(Box::pin(<E as $export>::open::<L>(lease, input)))
            }
        }
    };
}
function!(Runs, Export, DerefMut);
function!(Reads, ReadExport, Deref);

#[inline(always)]
fn proven<T: 'static, Fut: 'static>(future: Pin<Box<T>>) -> Pin<Box<Fut>> {
    let mut proven = Proven::<Fut>(None);
    let any: &mut dyn Any = &mut proven;

    match any.downcast_mut::<Proven<T>>() {
        Some(same) => same.0 = Some(future),
        None => panic!("this call names another future than the one its function makes"),
    }

    match proven.0 {
        Some(future) => future,
        None => consumed(),
    }
}

impl<E> Body<State<E::Function>, Input<E::Function>, Output<E::Function>> for Runs<E>
where
    E: Export + 'static,
{
    type Kept = ();

    fn kept(self) {}

    #[inline(always)]
    async fn run(
        state: &mut dyn Any,
        call: Packed<(), Input<E::Function>>,
        mut around: Around<'_, Output<E::Function>>,
    ) {
        let (input, ()) = around.before(state, call);
        let output = E::run(typed(state), input).await;
        around.after(state, output);
    }
}
impl<E> Body<State<E::Function>, Input<E::Function>, Output<E::Function>> for Reads<E>
where
    E: Export + 'static,
{
    type Kept = ();

    fn kept(self) {}

    fn id() -> TypeId {
        Runs::<E>::id()
    }

    #[inline(always)]
    fn run(
        state: &mut dyn Any,
        call: Packed<(), Input<E::Function>>,
        around: Around<'_, Output<E::Function>>,
    ) -> impl Future<Output = ()> {
        Runs::<E>::run(state, call, around)
    }
}

impl<S: 'static, I: 'static, O: 'static, F> Body<S, I, O> for F
where
    F: for<'s> AsyncFnOnce(&'s mut S, I) -> O + Send + 'static,
{
    type Kept = F;

    fn kept(self) -> F {
        self
    }

    fn run(
        state: &mut dyn Any,
        call: Packed<F, I>,
        around: Around<'_, O>,
    ) -> impl Future<Output = ()> {
        closure(state, call, around)
    }
}

async fn closure<S: 'static, F, I, O>(
    state: &mut dyn Any,
    call: Packed<F, I>,
    mut around: Around<'_, O>,
) where
    F: for<'s> AsyncFnOnce(&'s mut S, I) -> O,
{
    let (input, function) = around.before(state, call);
    let output = function(typed(state), input).await;
    around.after(state, output);
}

pub fn boxed<'a, S: 'static, I: 'static, O: 'static, F: Body<S, I, O>>(
    state: &'a mut dyn Any,
    call: Packed<F::Kept, I>,
    around: Around<'a, O>,
) -> LocalFuture<'a, ()> {
    Box::pin(F::run(state, call, around))
}

pub fn boxed_closure<'a, S: 'static, F, I, O>(
    state: &'a mut dyn Any,
    call: Packed<F, I>,
    around: Around<'a, O>,
) -> LocalFuture<'a, ()>
where
    F: for<'s> AsyncFnOnce(&'s mut S, I) -> O + 'static,
    I: 'static,
    O: 'static,
{
    Box::pin(closure(state, call, around))
}

fn typed<S: 'static>(state: &mut dyn Any) -> &mut S {
    state.downcast_mut().unwrap_or_else(|| consumed())
}

impl<K, I> Packed<K, I> {
    pub fn new(input: I, kept: K) -> Self {
        Self(Some((input, kept)))
    }

    pub fn open(mut self) -> (I, K) {
        self.0.take().unwrap_or_else(|| consumed())
    }
}
impl<K, I> Drop for Packed<K, I> {
    // Dropping the input and what the closure kept can both panic. As two fields the second panic aborts the process.
    fn drop(&mut self) {
        if let Some((input, kept)) = self.0.take() {
            drop(keep_during(kept, || drop(input)));
        }
    }
}

impl<O> Around<'_, O> {
    pub fn before<K, I>(&mut self, state: &mut dyn Any, call: Packed<K, I>) -> (I, K) {
        match &mut self.hooks {
            Some(hooks) => keep_during(call, || hooks.before(state, self.operation)).0,
            None => call,
        }
        .open()
    }

    pub fn after(self, state: &mut dyn Any, output: O) {
        let output = match self.hooks {
            Some(hooks) => keep_during(output, || hooks.after(state, self.operation)).0,
            None => output,
        };

        if let Some(answer) = self.answer {
            answer.answer(output);
        }
    }
}

shows! {
    ['a, O] Around<'a, O> (around => operation: around.operation);
}
