mod arity;
mod impls;

pub use impls::*;

use super::*;
use crate::{
    AktorCall,
    call::Names,
    latest::{Open, Opened},
    message::body::{Reads, Runs},
};
use core::{
    marker::PhantomData,
    ops::{Deref, DerefMut},
};

/// What `#[aktor]` gives a function besides the call. You reach it with the function's name, like `add::latest(&app)`.
#[derive(Debug)]
pub struct Function<Export, Access, State, Signature, Role = (), Codec = DataCodec> {
    marker: PhantomData<Marker<Export, Access, State, Signature, Role, Codec>>,
}

type Marker<Export, Access, State, Signature, Role, Codec> =
    fn(Export, Access, State, Signature, Role, Codec);

#[doc(hidden)]
#[derive(Debug)]
pub enum Read {}

#[doc(hidden)]
#[derive(Debug)]
pub enum Write {}

#[doc(hidden)]
#[derive(Debug)]
pub struct Generic<Access>(PhantomData<Access>);

#[cfg(aktor_calls_only)]
#[doc(hidden)]
#[derive(Debug)]
pub enum Page {}

#[doc(hidden)]
pub type ReadFn<E, S, F, R = (), C = DataCodec> = Function<E, Read, S, F, R, C>;
#[doc(hidden)]
pub type WriteFn<E, S, F, R = (), C = DataCodec> = Function<E, Write, S, F, R, C>;
#[doc(hidden)]
pub type GenericReadFn<E, S, F, R = ()> = Function<E, Generic<Read>, S, F, R, Native>;
#[doc(hidden)]
pub type GenericWriteFn<E, S, F, R = ()> = Function<E, Generic<Write>, S, F, R, Native>;
#[cfg(aktor_calls_only)]
#[doc(hidden)]
pub type PageFn<E, S, F, R = (), C = DataCodec> = Function<E, Page, S, F, R, C>;

#[doc(hidden)]
pub trait Access {}

#[doc(hidden)]
pub trait Signature {
    type Input;
    type Output;
}

#[doc(hidden)]
#[derive(Debug)]
pub struct Many<I, O>(PhantomData<fn(I) -> O>);

// Don't ask for `'static` in the impls a call's future goes through, and don't put the same type in there twice.
// For `Send` rustc gives every `&'static str` its own lifetime, and nobody could spawn a call with one in it.
#[doc(hidden)]
pub trait Described {
    type Export;
    type State;
    type Input;
    type Output;
    type Role;
    type Codec;
    type On<Actual>;
}

#[doc(hidden)]
pub trait Export {
    type Function: Described;

    const REMOTE: bool = false;
    const NAME: &'static str;
    const ARGUMENTS: &'static [&'static str] = &[];

    fn run(
        state: &mut State<Self::Function>,
        input: Input<Self::Function>,
    ) -> impl Future<Output = Output<Self::Function>>;

    #[inline(always)]
    fn open<L>(
        mut lease: L,
        input: Input<Self::Function>,
    ) -> impl Future<Output = (L, Output<Self::Function>)>
    where
        L: DerefMut<Target = State<Self::Function>>,
    {
        async move {
            let output = Self::run(&mut lease, input).await;
            (lease, output)
        }
    }
}

#[doc(hidden)]
pub trait ReadExport {
    type Function: Described;

    const REMOTE: bool = false;
    const NAME: &'static str;
    const ARGUMENTS: &'static [&'static str] = &[];

    fn run(
        state: &State<Self::Function>,
        input: Input<Self::Function>,
    ) -> impl Future<Output = Output<Self::Function>>;

    #[inline(always)]
    fn open<L>(
        lease: L,
        input: Input<Self::Function>,
    ) -> impl Future<Output = (L, Output<Self::Function>)>
    where
        L: Deref<Target = State<Self::Function>>,
    {
        async move {
            let output = Self::run(&lease, input).await;
            (lease, output)
        }
    }
}

#[cfg(aktor_calls_only)]
#[doc(hidden)]
pub trait Exported {
    type Function: Described;

    const REMOTE: bool = false;
    const NAME: &'static str;
    const ARGUMENTS: &'static [&'static str] = &[];
}
#[cfg(not(aktor_calls_only))]
#[doc(hidden)]
pub use Export as Exported;

#[doc(hidden)]
pub type Reading<'f, T, Mode, D, Fut> = AktorCall<
    T,
    <D as Described>::Input,
    <T as ReadDispatch<Mode, D>>::Request<Reads<<D as Described>::Export>, Fut>,
    Open<
        'f,
        <T as ReadDispatch<Mode, D>>::Lease,
        Names<'static, (D, Reads<<D as Described>::Export>)>,
    >,
>;
#[doc(hidden)]
pub type Writing<'f, T, Mode, D, Fut> = AktorCall<
    T,
    <D as Described>::Input,
    <T as WriteDispatch<Mode, D>>::Request<Runs<<D as Described>::Export>, Fut>,
    Open<
        'f,
        <T as WriteDispatch<Mode, D>>::Lease,
        Names<'static, (D, Runs<<D as Described>::Export>)>,
    >,
>;
#[doc(hidden)]
pub type WriteSession<T, Mode, D, Actual, Fut> = Opened<
    <D as Described>::On<Actual>,
    Runs<<D as Described>::Export>,
    <T as WriteState<State<D>, Actual, Mode>>::Lease,
    Fut,
    T,
>;
#[cfg(aktor_calls_only)]
#[doc(hidden)]
pub type PageSession<D, Actual, Sender, Results> = (
    crate::latest::AktorLatestOf<<D as Described>::On<Actual>, Sender>,
    Results,
);
#[cfg(aktor_calls_only)]
#[doc(hidden)]
pub type Paging<T, Mode, D> = AktorCall<
    T,
    <D as Described>::Input,
    <T as Transport<
        <D as Described>::State,
        <D as Described>::Input,
        <D as Described>::Output,
        <D as Described>::Role,
        <D as Described>::Codec,
        Mode,
    >>::Request,
    crate::latest::OpenPage<D>,
>;
